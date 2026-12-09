package metrics

import (
	"math"
	"sort"
	"sync"
	"time"
)

// Histogram is a fixed geometric-bucket latency histogram (microsecond base).
type Histogram struct {
	mu      sync.Mutex
	buckets []uint64
	count   uint64
	sumNS   uint64
	minNS   uint64
	maxNS   uint64
	base    float64 // first bucket lower bound, in ns
	ratio   float64
}

// NewLatencyHistogram covers roughly 1us..16s with ~1.03 growth (~560 buckets).
func NewLatencyHistogram() *Histogram {
	return &Histogram{
		buckets: make([]uint64, 560),
		base:    float64(time.Microsecond),
		ratio:   1.03,
		minNS:   math.MaxUint64,
	}
}

func (h *Histogram) bucketIndex(ns float64) int {
	if ns <= h.base {
		return 0
	}
	idx := int(math.Log(ns/h.base)/math.Log(h.ratio)) + 1
	if idx < 0 {
		return 0
	}
	if idx >= len(h.buckets) {
		return len(h.buckets) - 1
	}
	return idx
}

func (h *Histogram) Observe(d time.Duration) {
	ns := uint64(d)
	h.mu.Lock()
	h.buckets[h.bucketIndex(float64(ns))]++
	h.count++
	h.sumNS += ns
	if ns < h.minNS {
		h.minNS = ns
	}
	if ns > h.maxNS {
		h.maxNS = ns
	}
	h.mu.Unlock()
}

// Snapshot is an immutable summary copy.
type Snapshot struct {
	Count uint64
	Min   time.Duration
	Max   time.Duration
	Mean  time.Duration
	P50   time.Duration
	P95   time.Duration
	P99   time.Duration
	P999  time.Duration
}

func (h *Histogram) Snapshot() Snapshot {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.count == 0 {
		return Snapshot{}
	}
	snap := Snapshot{
		Count: h.count,
		Min:   time.Duration(h.minNS),
		Max:   time.Duration(h.maxNS),
		Mean:  time.Duration(h.sumNS / h.count),
	}
	targets := map[float64]*time.Duration{
		0.50:  &snap.P50,
		0.95:  &snap.P95,
		0.99:  &snap.P99,
		0.999: &snap.P999,
	}
	qs := make([]float64, 0, len(targets))
	for q := range targets {
		qs = append(qs, q)
	}
	sort.Float64s(qs)

	rank := uint64(0)
	qi := 0
	for bi, bcount := range h.buckets {
		rank += bcount
		for qi < len(qs) && float64(rank) >= qs[qi]*float64(h.count) {
			upper := h.base * math.Pow(h.ratio, float64(bi+1))
			*targets[qs[qi]] = time.Duration(upper)
			qi++
		}
	}
	return snap
}
