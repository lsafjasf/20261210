package resolver

import (
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Metrics is the observable window into the dual-generation serving
// period. All counters are lock-free; latency samples are kept so the
// test/demo can assert the <=20ms added-latency SLO with percentiles.
type Metrics struct {
	lookupsOld     atomic.Uint64
	lookupsNew     atomic.Uint64
	errorHits      atomic.Uint64
	selectOK       atomic.Uint64
	selectFail     atomic.Uint64
	refreshes      atomic.Uint64
	refreshSkipped atomic.Uint64
	generationSwap atomic.Uint64
	staleEvicted   atomic.Uint64

	mu          sync.Mutex
	latencyNs   []int64
	convergence []time.Duration
}

func newMetrics() *Metrics {
	return &Metrics{latencyNs: make([]int64, 0, 4096)}
}

func (m *Metrics) recordLookup(fromNew bool, errHit bool, ok bool, added time.Duration) {
	if fromNew {
		m.lookupsNew.Add(1)
	} else {
		m.lookupsOld.Add(1)
	}
	if errHit {
		m.errorHits.Add(1)
	}
	if ok {
		m.selectOK.Add(1)
	} else {
		m.selectFail.Add(1)
	}
	m.mu.Lock()
	m.latencyNs = append(m.latencyNs, int64(added))
	m.mu.Unlock()
}

func (m *Metrics) recordConvergence(d time.Duration) {
	m.mu.Lock()
	m.convergence = append(m.convergence, d)
	m.mu.Unlock()
	m.staleEvicted.Add(1)
}

// Report is a point-in-time view of the SLO-relevant numbers.
type Report struct {
	LookupsOld       uint64
	LookupsNew       uint64
	ErrorHits        uint64
	SelectOK         uint64
	SelectFail       uint64
	SuccessRate      float64
	Refreshes        uint64
	RefreshesSkipped uint64
	GenerationSwaps  uint64
	StaleEvicted     uint64
	MaxConvergence   time.Duration
	P99AddedLatency  time.Duration
	MaxAddedLatency  time.Duration
}

func (m *Metrics) Report() Report {
	m.mu.Lock()
	lat := append([]int64(nil), m.latencyNs...)
	conv := append([]time.Duration(nil), m.convergence...)
	m.mu.Unlock()

	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	r := Report{
		LookupsOld:       m.lookupsOld.Load(),
		LookupsNew:       m.lookupsNew.Load(),
		ErrorHits:        m.errorHits.Load(),
		SelectOK:         m.selectOK.Load(),
		SelectFail:       m.selectFail.Load(),
		Refreshes:        m.refreshes.Load(),
		RefreshesSkipped: m.refreshSkipped.Load(),
		GenerationSwaps:  m.generationSwap.Load(),
		StaleEvicted:     m.staleEvicted.Load(),
	}
	total := r.SelectOK + r.SelectFail
	if total > 0 {
		r.SuccessRate = float64(r.SelectOK) / float64(total)
	}
	if len(lat) > 0 {
		r.P99AddedLatency = time.Duration(lat[len(lat)*99/100])
		r.MaxAddedLatency = time.Duration(lat[len(lat)-1])
	}
	for _, d := range conv {
		if d > r.MaxConvergence {
			r.MaxConvergence = d
		}
	}
	return r
}
