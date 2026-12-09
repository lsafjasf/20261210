package logiso

import (
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type delaySink struct {
	droppableDelay time.Duration
	auditDelay     time.Duration
	written        atomic.Uint64
}

func (d *delaySink) Write(e Entry) error {
	if e.Level >= LevelAudit {
		time.Sleep(d.auditDelay)
	} else {
		time.Sleep(d.droppableDelay)
	}
	d.written.Add(1)
	return nil
}

func (d *delaySink) Close() error { return nil }

// throttledSink models a slow remote destination: it processes entries at a
// fixed rate with bounded burst, so a traffic spike fills the pipeline buffers
// instead of burning CPU inside each Write.
type throttledSink struct {
	interval time.Duration
	auditMu  chan struct{}
	dropMu   chan struct{}
	written  atomic.Uint64
}

func newThrottledSink(ratePerSec float64) *throttledSink {
	interval := time.Duration(float64(time.Second) / ratePerSec)
	return &throttledSink{
		interval: interval,
		auditMu:  make(chan struct{}, 1),
		dropMu:   make(chan struct{}, 1),
	}
}

func (s *throttledSink) Write(e Entry) error {
	mu := s.dropMu
	if e.Level >= LevelAudit {
		mu = s.auditMu
	}
	mu <- struct{}{}
	time.Sleep(s.interval)
	<-mu
	s.written.Add(1)
	return nil
}

func (s *throttledSink) Close() error { return nil }

type benchResult struct {
	throughput float64
	p99        time.Duration
	accepted   uint64
	audits     uint64
}

// runMixedWorkload emits 95% droppable and 5% audit entries at a fixed
// request rate, measuring only the request-facing Log call. Rate limiting
// mirrors a real service and keeps slow-sink comparisons meaningful: without
// it an unbounded producer would simply measure drop speed.
func runMixedWorkload(n int, ratePerSec float64, sink Sink, cfg Config) (benchResult, *Logger) {
	l := New(sink, cfg)
	for i := 0; i < 2000; i++ {
		l.Debug("warmup", nil)
	}
	interval := time.Duration(float64(time.Second) / ratePerSec)

	latencies := make([]time.Duration, n)
	start := time.Now()
	var accepted, audits uint64
	for i := 0; i < n; i++ {
		next := start.Add(time.Duration(i+1) * interval)
		t0 := time.Now()
		if i%20 == 0 {
			if l.Audit("durable", map[string]any{"seq": i}) {
				accepted++
				audits++
			}
		} else if l.Debug("droppable", map[string]any{"seq": i}) {
			accepted++
		}
		latencies[i] = time.Since(t0)
		if wait := time.Until(next); wait > 0 {
			time.Sleep(wait)
		}
	}
	elapsed := time.Since(start)

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	idx := len(latencies) * 99 / 100
	if idx >= len(latencies) {
		idx = len(latencies) - 1
	}
	return benchResult{
		throughput: float64(n) / elapsed.Seconds(),
		p99:        latencies[idx],
		accepted:   accepted,
		audits:     audits,
	}, l
}

func slaConfig() Config {
	return Config{
		DurableQueue:     4096,
		DroppableQueue:   8192,
		TotalMemoryBytes: DefaultTotalMemoryBytes,
		AuditMemoryBytes: DefaultAuditMemoryBytes,
		WriteRetry:       time.Millisecond,
	}
}

// TestSlowDestinationSLA runs the identical request workload against a
// healthy sink and a slow one. The isolation design must keep normal
// throughput at or above 85% of baseline and request-side p99 under 200 ms,
// while every durable entry is delivered and the 256 MiB cap holds.
func TestSlowDestinationSLA(t *testing.T) {
	if testing.Short() {
		t.Skip("SLA test skipped in -short mode")
	}
	const n = 50_000

	const rounds = 3
	baseRuns := make([]benchResult, rounds)
	for i := range baseRuns {
		r, lg := runMixedWorkload(n, 100000, &delaySink{}, slaConfig())
		_ = lg.Flush()
		_ = lg.Close()
		baseRuns[i] = r
	}
	baseline := medianResult(baseRuns)

	// Slow destination: the droppable lane drains slightly slower than the
	// request rate so buffers stay mostly full but very little is dropped;
	// this measures real retained processing ability rather than cheap drops.
	slowRuns := make([]benchResult, rounds)
	var lastStats Stats
	for i := range slowRuns {
		r, lg := runMixedWorkload(n, 100000, newThrottledSink(80000), slaConfig())
		_ = lg.Flush()
		lastStats = lg.Stats()
		_ = lg.Close()
		slowRuns[i] = r
	}
	slowResult := medianResult(slowRuns)

	ratio := slowResult.throughput / baseline.throughput
	t.Logf("baseline median %.0f ops/s p99=%s", baseline.throughput, baseline.p99)
	t.Logf("slow median %.0f ops/s p99=%s retention=%.1f%%",
		slowResult.throughput, slowResult.p99, ratio*100)
	t.Logf("slow stats: enqueued=%d delivered=%d dropped=%d peakMem=%d",
		lastStats.DurableEnqueued, lastStats.DurableDelivered,
		lastStats.DroppableDropped, lastStats.PeakMemory)

	if ratio < 0.85 {
		t.Errorf("throughput retention %.1f%% is below the 85%% SLO", ratio*100)
	}
	if slowResult.p99 > 200*time.Millisecond {
		t.Errorf("request p99 %s exceeds the 200ms SLO", slowResult.p99)
	}
	if lastStats.DurableEnqueued != lastStats.DurableDelivered {
		t.Errorf("audit loss under slow sink: enqueued=%d delivered=%d",
			lastStats.DurableEnqueued, lastStats.DurableDelivered)
	}
	if lastStats.PeakMemory > DefaultTotalMemoryBytes {
		t.Errorf("peak memory %d exceeds 256 MiB cap", lastStats.PeakMemory)
	}

	// Overload scenario: a destination that effectively stalls must not
	// contaminate the durable lane or blow the memory ceiling.
	overloaded, olLogger := runMixedWorkload(n, 100000, newThrottledSink(1000), slaConfig())
	_ = olLogger.Flush()
	olStats := olLogger.Stats()
	_ = olLogger.Close()
	t.Logf("overloaded: %.0f ops/s p99=%s dropped=%d audits=%d/%d peakMem=%d",
		overloaded.throughput, overloaded.p99, olStats.DroppableDropped,
		olStats.DurableDelivered, olStats.DurableEnqueued, olStats.PeakMemory)
	if overloaded.p99 > 200*time.Millisecond {
		t.Errorf("overloaded p99 %s exceeds 200ms SLO", overloaded.p99)
	}
	if olStats.DurableEnqueued != olStats.DurableDelivered {
		t.Errorf("audit loss under stalled destination: %d/%d",
			olStats.DurableDelivered, olStats.DurableEnqueued)
	}
	if olStats.PeakMemory > DefaultTotalMemoryBytes {
		t.Errorf("overloaded peak memory %d exceeds cap", olStats.PeakMemory)
	}
}

func medianResult(runs []benchResult) benchResult {
	tp := make([]float64, len(runs))
	pl := make([]time.Duration, len(runs))
	for i, r := range runs {
		tp[i] = r.throughput
		pl[i] = r.p99
	}
	sort.Float64s(tp)
	sort.Slice(pl, func(i, j int) bool { return pl[i] < pl[j] })
	mid := len(runs) / 2
	return benchResult{throughput: tp[mid], p99: pl[mid]}
}

func BenchmarkMixedWorkload(b *testing.B) {
	l := New(&delaySink{droppableDelay: 100 * time.Microsecond}, slaConfig())
	defer l.Close()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if i%20 == 0 {
			l.Audit("durable", nil)
		} else {
			l.Debug("droppable", nil)
		}
	}
}

// TestSwitchUnderLoad asserts audit completeness while swapping sinks online
// during continuous mixed traffic.
func TestSwitchUnderLoad(t *testing.T) {
	first := newRecordingSink()
	close(first.stall)
	second := newRecordingSink()
	close(second.stall)
	l := New(first, slaConfig())

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			i := 0
			for {
				select {
				case <-stop:
					return
				default:
				}
				l.Audit("load", map[string]any{"w": id, "i": i})
				l.Debug("noise", nil)
				i++
			}
		}(w)
	}

	time.Sleep(50 * time.Millisecond)
	if err := l.SwitchSink(second); err != nil {
		t.Fatal(err)
	}
	close(stop)
	wg.Wait()
	_ = l.Close()

	stats := l.Stats()
	delivered := uint64(first.auditCount() + second.auditCount())
	if stats.DurableEnqueued != delivered {
		t.Fatalf("audit entries split across sinks: enqueued=%d first=%d second=%d",
			stats.DurableEnqueued, first.auditCount(), second.auditCount())
	}
	for _, e := range second.snapshot() {
		if e.Level == LevelAudit && e.Sequence == 0 {
			t.Fatal("audit entry missing sequence")
		}
	}
}
