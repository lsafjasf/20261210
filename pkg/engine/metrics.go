package engine

import (
	"sync"
	"sync/atomic"
	"time"
)

type counter struct{ v int64 }

func (c *counter) Add(d int64) { atomic.AddInt64(&c.v, d) }
func (c *counter) Get() int64  { return atomic.LoadInt64(&c.v) }

type metrics struct {
	submitted          counter
	completed          counter
	rejected           counter
	inlineRan          counter
	running            counter
	ownersRetired      counter
	orphansCreated     counter
	orphansReclaimed   counter
	reapDeadlineMissed counter
	stuck              counter
}

func newMetrics() *metrics { return &metrics{} }

// latencyHistogram is a fixed-bucket histogram, keeping memory bounded
// regardless of request volume. Bucket upper bounds are in milliseconds.
type latencyHistogram struct {
	mu      sync.Mutex
	buckets []int64
	bounds  []float64 // millisecond upper bounds
	count   int64
	sum     float64
	max     float64
}

func newLatencyHistogram() *latencyHistogram {
	return &latencyHistogram{
		bounds: []float64{1, 2, 5, 10, 20, 35, 50, 75, 100, 150, 200, 300, 500, 1000, 2000, 5000, 30000},
	}
}

func (h *latencyHistogram) observe(d time.Duration) {
	ms := float64(d) / float64(time.Millisecond)
	h.mu.Lock()
	defer h.mu.Unlock()
	h.count++
	h.sum += ms
	if ms > h.max {
		h.max = ms
	}
	for i, b := range h.bounds {
		if ms <= b {
			h.ensure(i)
			h.buckets[i]++
			return
		}
	}
	h.ensure(len(h.bounds))
	h.buckets[len(h.bounds)]++
}

func (h *latencyHistogram) observeReclaim(d time.Duration) { h.observe(d) }

func (h *latencyHistogram) ensure(i int) {
	if len(h.buckets) <= i {
		grown := make([]int64, i+1)
		copy(grown, h.buckets)
		h.buckets = grown
	}
}

// percentile returns the estimated p-th percentile in milliseconds.
func (h *latencyHistogram) percentile(p float64) float64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.count == 0 {
		return 0
	}
	target := float64(h.count) * p
	var cum int64
	for i, n := range h.buckets {
		cum += n
		if float64(cum) >= target {
			if i < len(h.bounds) {
				return h.bounds[i]
			}
			return h.max
		}
	}
	return h.max
}

func (h *latencyHistogram) snapshot() (count int64, avgMs, p99Ms, maxMs float64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.count == 0 {
		return 0, 0, 0, 0
	}
	p99 := h.percentileLocked(0.99)
	return h.count, h.sum / float64(h.count), p99, h.max
}

func (h *latencyHistogram) percentileLocked(p float64) float64 {
	target := float64(h.count) * p
	var cum int64
	for i, n := range h.buckets {
		cum += n
		if float64(cum) >= target {
			if i < len(h.bounds) {
				return h.bounds[i]
			}
			return h.max
		}
	}
	return h.max
}
