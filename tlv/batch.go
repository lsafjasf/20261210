package tlv

import (
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

// DefaultMaxParallelismDegradation is the maximum allowed drop from the
// base worker count under resource pressure: 20%.
const DefaultMaxParallelismDegradation = 0.20

// Message is one unit of batch work.
type Message struct {
	ID    int
	Input []byte
}

// Outcome is the per-message result. Every input produces exactly one
// Outcome; parser failures carry a stable ErrorClass instead of panicking.
type Outcome struct {
	ID    int
	Nodes []Node
	Err   error
	Class ErrorClass
}

// Stats summarizes a finished batch.
type Stats struct {
	Total       int
	Succeeded   int
	Failed      int
	Panics      int64
	MinWorkers  int
	PeakWorkers int
	Budget      Snapshot
}

// SuccessRate returns succeeded/total in the range [0,1].
func (s Stats) SuccessRate() float64 {
	if s.Total == 0 {
		return 1
	}
	return float64(s.Succeeded) / float64(s.Total)
}

// BatchConfig controls one batch run.
type BatchConfig struct {
	// Workers is the base parallelism. <= 0 means runtime.NumCPU().
	Workers int
	// MaxDegradation caps how far parallelism may drop under pressure.
	MaxDegradation float64
	// Feedback, if non-nil, is polled between messages. A true result means
	// "resource pressure": one worker yields until pressure clears.
	Feedback func() bool
}

// Batch parses every message under the shared budget. It is deterministic
// in classification (outcomes are returned in input order) while parsing
// concurrently. It never returns a worker panic as a crash: a recovered
// panic becomes ClassBudget (defensive; the parser itself is panic-free).
func Batch(messages []Message, b *Budget, cfg BatchConfig) ([]Outcome, Stats) {
	if b == nil {
		b = NewBudget(Limits{}, 0, 0)
	}
	base := cfg.Workers
	if base <= 0 {
		base = runtime.NumCPU()
	}
	if base > len(messages) && len(messages) > 0 {
		base = len(messages)
	}
	degradation := cfg.MaxDegradation
	if degradation <= 0 {
		degradation = DefaultMaxParallelismDegradation
	}
	minWorkers := int(float64(base) * (1 - degradation))
	if minWorkers < 1 {
		minWorkers = 1
	}

	outcomes := make([]Outcome, len(messages))
	if len(messages) == 0 {
		return outcomes, Stats{}
	}

	var (
		jobs    = make(chan int)
		wg      sync.WaitGroup
		panics  atomic.Int64
		stopMon = make(chan struct{})
		monDone sync.WaitGroup

		// sem is a fixed-capacity, pre-filled counting semaphore.
		// Occupancy is derived as base-len(sem); the monitor only changes
		// targetSlots and workers gate on occupancy, so the channel is
		// never drained externally and the mechanism is deadlock-free.
		sem         = make(chan struct{}, base)
		targetSlots atomic.Int32
		peakActive  atomic.Int32
	)
	for range base {
		sem <- struct{}{}
	}
	targetSlots.Store(int32(base))

	if cfg.Feedback != nil {
		monDone.Add(1)
		go func() {
			defer monDone.Done()
			ticker := time.NewTicker(time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-stopMon:
					return
				case <-ticker.C:
					underPressure := cfg.Feedback()
					if underPressure {
						targetSlots.Store(int32(minWorkers))
					} else {
						targetSlots.Store(int32(base))
					}
				}
			}
		}()
	}

	worker := func() {
		defer wg.Done()
		for {
			// Wait until occupancy is below the adaptive target.
			for int32(base-len(sem)) >= targetSlots.Load() {
				runtime.Gosched()
			}
			select {
			case <-sem:
				active := int32(base - len(sem))
				for {
					p := peakActive.Load()
					if active <= p || peakActive.CompareAndSwap(p, active) {
						break
					}
				}
			default:
				runtime.Gosched()
				continue
			}
			idx, ok := <-jobs
			if !ok {
				sem <- struct{}{}
				return
			}
			outcomes[idx] = parseOne(messages[idx], b, &panics)
			sem <- struct{}{}
		}
	}

	wg.Add(base)
	for range base {
		go worker()
	}
	for i := range messages {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	close(stopMon)
	monDone.Wait()

	stats := computeStats(outcomes, panics.Load(), minWorkers,
		int(peakActive.Load()), b)
	return outcomes, stats
}

func parseOne(m Message, b *Budget, panics *atomic.Int64) (o Outcome) {
	o.ID = m.ID
	defer func() {
		if r := recover(); r != nil {
			panics.Add(1)
			o.Class = ClassBudget
			o.Err = newError(ClassBudget, "internal failure contained")
			o.Nodes = nil
		}
	}()
	nodes, err := Parse(m.Input, b)
	o.Nodes = nodes
	o.Err = err
	o.Class = ClassOf(err)
	return o
}

func computeStats(outcomes []Outcome, panics int64, minW, peakW int, b *Budget) Stats {
	st := Stats{
		Total:       len(outcomes),
		Panics:      panics,
		MinWorkers:  minW,
		PeakWorkers: peakW,
		Budget:      b.snapshot(),
	}
	for _, o := range outcomes {
		if o.Class == ClassOK {
			st.Succeeded++
		} else {
			st.Failed++
		}
	}
	return st
}

// StatsOf recomputes batch statistics from outcomes and budget state.
func StatsOf(outcomes []Outcome, b *Budget, minWorkers, peakWorkers int, panics int64) Stats {
	return computeStats(outcomes, panics, minWorkers, peakWorkers, b)
}
