package lease

import (
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Histogram is a fixed-boundary latency histogram with lock-free bucket
// increments. It is used for production-style p50/p99 reporting.
type Histogram struct {
	bounds  []float64 // seconds, strictly increasing
	buckets []atomic.Int64
	count   atomic.Int64
	sumNS   atomic.Int64
	minNS   atomic.Int64
	maxNS   atomic.Int64
}

// NewLatencyHistogram builds exponential-ish boundaries from 1us to 30s.
func NewLatencyHistogram() *Histogram {
	bounds := make([]float64, 0, 48)
	for us := 1.0; us <= 30_000_000; us *= 2 {
		bounds = append(bounds, us/1e6)
	}
	bounds = append(bounds, 30.0)
	h := &Histogram{bounds: bounds, buckets: make([]atomic.Int64, len(bounds)+1)}
	h.minNS.Store(1 << 62)
	return h
}

// Record observes a duration.
func (h *Histogram) Record(d time.Duration) {
	if h == nil {
		return
	}
	ns := d.Nanoseconds()
	h.count.Add(1)
	h.sumNS.Add(ns)
	for i, b := range h.bounds {
		if d.Seconds() <= b {
			h.buckets[i].Add(1)
			break
		}
		if i == len(h.bounds)-1 {
			h.buckets[len(h.bounds)].Add(1)
		}
	}
	for {
		cur := h.minNS.Load()
		if ns >= cur || h.minNS.CompareAndSwap(cur, ns) {
			break
		}
	}
	for {
		cur := h.maxNS.Load()
		if ns <= cur || h.maxNS.CompareAndSwap(cur, ns) {
			break
		}
	}
}

// Snapshot is an immutable percentile report.
type Snapshot struct {
	Count int64
	Min   time.Duration
	Max   time.Duration
	Mean  time.Duration
	P50   time.Duration
	P99   time.Duration
	P999  time.Duration
}

// Percentiles estimates quantiles from cumulative buckets using linear
// interpolation inside the containing bucket.
func (h *Histogram) Percentiles() Snapshot {
	count := h.count.Load()
	snap := Snapshot{Count: count}
	if count == 0 {
		return snap
	}
	snap.Min = time.Duration(h.minNS.Load())
	snap.Max = time.Duration(h.maxNS.Load())
	snap.Mean = time.Duration(h.sumNS.Load() / count)

	cum := make([]int64, len(h.buckets)+1)
	var acc int64
	for i := range h.buckets {
		acc += h.buckets[i].Load()
		cum[i] = acc
	}
	cum[len(h.buckets)] = count

	quantile := func(q float64) time.Duration {
		target := int64(float64(count)*q + 0.5)
		if target < 1 {
			target = 1
		}
		for i, c := range cum {
			if c >= target {
				upper := h.bounds[i]
				lower := 0.0
				if i > 0 {
					lower = h.bounds[i-1]
				}
				prev := int64(0)
				if i > 0 {
					prev = cum[i-1]
				}
				widthCount := c - prev
				if widthCount <= 0 {
					return time.Duration(upper * float64(time.Second))
				}
				frac := float64(target-prev) / float64(widthCount)
				secs := lower + (upper-lower)*frac
				return time.Duration(secs * float64(time.Second))
			}
		}
		return snap.Max
	}
	snap.P50 = quantile(0.50)
	snap.P99 = quantile(0.99)
	snap.P999 = quantile(0.999)
	// Bucket interpolation is an approximation; keep estimates inside the
	// observed range so reports never show e.g. p99 > max.
	clamp := func(d time.Duration) time.Duration {
		if d < snap.Min {
			return snap.Min
		}
		if d > snap.Max {
			return snap.Max
		}
		return d
	}
	snap.P50 = clamp(snap.P50)
	snap.P99 = clamp(snap.P99)
	snap.P999 = clamp(snap.P999)
	return snap
}

// SampleRecorder keeps exact samples for offline verification (used by the
// 100k simulation where precise p99 matters).
type SampleRecorder struct {
	mu      sync.Mutex
	samples []int64
}

func NewSampleRecorder(initial int) *SampleRecorder {
	return &SampleRecorder{samples: make([]int64, 0, initial)}
}

func (r *SampleRecorder) Record(d time.Duration) {
	r.mu.Lock()
	r.samples = append(r.samples, d.Nanoseconds())
	r.mu.Unlock()
}

// Percentiles returns exact sorted quantiles.
func (r *SampleRecorder) Percentiles() Snapshot {
	r.mu.Lock()
	ns := append([]int64(nil), r.samples...)
	r.mu.Unlock()
	if len(ns) == 0 {
		return Snapshot{}
	}
	sort.Slice(ns, func(i, j int) bool { return ns[i] < ns[j] })
	n := len(ns)
	q := func(p float64) time.Duration {
		idx := int(float64(n-1) * p)
		return time.Duration(ns[idx])
	}
	return Snapshot{
		Count: int64(n),
		Min:   time.Duration(ns[0]),
		Max:   time.Duration(ns[n-1]),
		Mean:  time.Duration(sumInt64(ns) / int64(n)),
		P50:   q(0.50),
		P99:   q(0.99),
		P999:  q(0.999),
	}
}

func sumInt64(xs []int64) int64 {
	var s int64
	for _, x := range xs {
		s += x
	}
	return s
}

// Metrics is the observable counters for a Manager.
type Metrics struct {
	AcquireTotal     atomic.Int64
	AcquireSuccess   atomic.Int64
	AcquireRejected  atomic.Int64
	BurstThrottled   atomic.Int64
	AdmissionTimeout atomic.Int64
	FenceRejected    atomic.Int64
	SweepRuns        atomic.Int64
	SweepCandidates  atomic.Int64
	ReclaimTotal     atomic.Int64
	ReclaimSLAExceed atomic.Int64
	ReclaimByReason  [5]atomic.Int64

	AcquireLatency *Histogram
	ReclaimLatency *Histogram
}

// NewMetrics creates metrics with fresh histograms.
func NewMetrics() *Metrics {
	return &Metrics{
		AcquireLatency: NewLatencyHistogram(),
		ReclaimLatency: NewLatencyHistogram(),
	}
}

// ReclaimCountFor returns the counter for a reason.
func (m *Metrics) ReclaimCountFor(r Reason) int64 {
	switch r {
	case ReasonHalfClose:
		return m.ReclaimByReason[0].Load()
	case ReasonReplaced:
		return m.ReclaimByReason[1].Load()
	case ReasonIdle:
		return m.ReclaimByReason[2].Load()
	case ReasonClosed:
		return m.ReclaimByReason[3].Load()
	case ReasonShutdown:
		return m.ReclaimByReason[4].Load()
	default:
		return 0
	}
}

func reasonIndex(r Reason) int {
	switch r {
	case ReasonHalfClose:
		return 0
	case ReasonReplaced:
		return 1
	case ReasonIdle:
		return 2
	case ReasonClosed:
		return 3
	case ReasonShutdown:
		return 4
	default:
		return -1
	}
}
