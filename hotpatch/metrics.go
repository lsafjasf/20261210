package hotpatch

import (
	"math"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// latencyRing keeps the most recent N latencies for quantile estimation.
// A ring is allocation-stable and gives an accurate p99 under steady load.
type latencyRing struct {
	mu      sync.Mutex
	samples []time.Duration
	next    int
	full    bool
}

func newLatencyRing(capacity int) *latencyRing {
	return &latencyRing{samples: make([]time.Duration, capacity)}
}

func (r *latencyRing) record(d time.Duration) {
	r.mu.Lock()
	r.samples[r.next] = d
	r.next = (r.next + 1) % len(r.samples)
	if r.next == 0 {
		r.full = true
	}
	r.mu.Unlock()
}

// quantile returns the q quantile (0..1) over retained samples.
func (r *latencyRing) quantile(q float64) time.Duration {
	r.mu.Lock()
	n := r.next
	if r.full {
		n = len(r.samples)
	}
	cp := make([]time.Duration, n)
	if r.full {
		copy(cp, r.samples)
	} else {
		copy(cp, r.samples[:n])
	}
	r.mu.Unlock()

	if len(cp) == 0 {
		return 0
	}
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	idx := int(math.Ceil(q*float64(len(cp)))) - 1
	if idx < 0 {
		idx = 0
	}
	return cp[idx]
}

// counters holds lock-free request accounting.
type counters struct {
	total         atomic.Uint64
	bizErrors     atomic.Uint64
	shadowTotal   atomic.Uint64
	shadowDropped atomic.Uint64
	mismatch      atomic.Uint64
	match         atomic.Uint64
	shadowBusyNs  atomic.Int64
}

// cpuSampler estimates process-wide CPU utilisation as a ratio of total core
// capacity (1.0 = one full core, NumCPU = all cores) by polling /proc/self/stat.
type cpuSampler struct {
	ratio     atomic.Uint64 // math.Float64bits
	lastTicks uint64
	lastAt    time.Time
	cores     float64
	stop      chan struct{}
	done      chan struct{}
}

func startCPUSampler(interval time.Duration) *cpuSampler {
	s := &cpuSampler{
		cores: float64(runtime.NumCPU()),
		stop:  make(chan struct{}),
		done:  make(chan struct{}),
	}
	s.ratio.Store(math.Float64bits(0))
	ticks, ok := readProcCPUTicks()
	if ok {
		s.lastTicks = ticks
		s.lastAt = time.Now()
	}
	go s.loop(interval)
	return s
}

func (s *cpuSampler) loop(interval time.Duration) {
	defer close(s.done)
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-t.C:
			ticks, ok := readProcCPUTicks()
			now := time.Now()
			if !ok || s.lastAt.IsZero() {
				s.lastTicks, s.lastAt = ticks, now
				continue
			}
			wall := now.Sub(s.lastAt).Seconds() * s.cores
			if wall > 0 {
				util := (float64(ticks-s.lastTicks) * clockTick.Seconds()) / wall
				s.ratio.Store(math.Float64bits(util))
			}
			s.lastTicks, s.lastAt = ticks, now
		}
	}
}

var clockTick = time.Second / 100 // USER_HZ is 100 on Linux.

func readProcCPUTicks() (uint64, bool) {
	data, err := os.ReadFile("/proc/self/stat")
	if err != nil {
		return 0, false
	}
	// comm (field 2) may contain spaces/parens; split after the final ')'.
	rest := string(data)
	idx := strings.LastIndex(rest, ")")
	if idx < 0 {
		return 0, false
	}
	fields := strings.Fields(rest[idx+1:])
	// After comm: field3=state ... utime is field14 overall => index 11 here.
	if len(fields) < 13 {
		return 0, false
	}
	utime, err1 := strconv.ParseUint(fields[11], 10, 64)
	stime, err2 := strconv.ParseUint(fields[12], 10, 64)
	if err1 != nil || err2 != nil {
		return 0, false
	}
	return utime + stime, true
}

func (s *cpuSampler) utilisation() float64 {
	return math.Float64frombits(s.ratio.Load())
}

func (s *cpuSampler) close() {
	close(s.stop)
	<-s.done
}
