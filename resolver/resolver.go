package resolver

import (
	"errors"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

// ErrNoHealthyUpstream is returned when no generation can offer a
// healthy address. It is counted against the 99.9% selection SLO.
var ErrNoHealthyUpstream = errors.New("resolver: no healthy upstream")

// Config tunes the parallel-serving and phase-out behaviour.
type Config struct {
	// RolloutStep is how much traffic weight moves to the new
	// generation per RolloutInterval (gradual phase-out).
	RolloutStep     float64
	RolloutInterval time.Duration
	// RetireGrace is how long the old generation is kept after its
	// weight reaches zero before it is dropped from the snapshot.
	RetireGrace time.Duration
}

func (c *Config) withDefaults() {
	if c.RolloutStep <= 0 {
		c.RolloutStep = 0.1
	}
	if c.RolloutInterval <= 0 {
		c.RolloutInterval = 500 * time.Millisecond
	}
	if c.RetireGrace <= 0 {
		c.RetireGrace = 2 * time.Second
	}
}

// Resolver serves two generations of resolution results in parallel
// and phases the old one out gradually.
type Resolver struct {
	cfg     Config
	metrics *Metrics

	snap atomic.Pointer[snapshot]

	mu        sync.Mutex
	zeroSince time.Time // when old-generation weight first hit 0
	rng       *rand.Rand

	stopCh  chan struct{}
	stopped chan struct{}
}

// New builds a Resolver serving the initial generation.
func New(cfg Config, initial *Generation) *Resolver {
	cfg.withDefaults()
	r := &Resolver{
		cfg:     cfg,
		metrics: newMetrics(),
		rng:     rand.New(rand.NewSource(time.Now().UnixNano())),
		stopCh:  make(chan struct{}),
		stopped: make(chan struct{}),
	}
	r.snap.Store(&snapshot{new: initial, newWeight: 1, health: map[string]bool{}})
	go r.rolloutLoop()
	return r
}

// Metrics exposes the observable window.
func (r *Resolver) Metrics() *Metrics { return r.metrics }

// Publish installs a newer generation. From this point both the old
// and the new set carry traffic; the rollout loop shifts weight to
// the new generation and eventually retires the old one.
func (r *Resolver) Publish(next *Generation) {
	r.mu.Lock()
	defer r.mu.Unlock()
	cur := r.snap.Load()
	if cur.new != nil && next.ID <= cur.new.ID {
		return // stale or duplicate publish
	}
	health := make(map[string]bool, len(cur.health))
	for k, v := range cur.health {
		health[k] = v
	}
	r.snap.Store(&snapshot{
		old:       cur.new,
		new:       next,
		newWeight: 0,
		health:    health,
	})
	r.zeroSince = time.Time{}
	r.metrics.generationSwap.Add(1)
}

// Resolve picks a healthy upstream address from the two live
// generations according to the current rollout weight.
func (r *Resolver) Resolve() (Address, error) {
	start := time.Now()
	s := r.snap.Load()

	r.mu.Lock()
	roll := r.rng.Float64()
	r.mu.Unlock()

	fromNew := s.old == nil || roll < s.newWeight
	addr, errHit, ok := r.pick(s, fromNew)
	if !ok && s.old != nil {
		// The weighted pick found nothing healthy; fall back to the
		// other generation before giving up (keeps success rate high
		// while a generation is mid-convergence).
		if a2, eh2, ok2 := r.pick(s, !fromNew); ok2 {
			fromNew = !fromNew
			addr, errHit, ok = a2, eh2, ok2
		}
	}
	r.metrics.recordLookup(fromNew, errHit, ok, time.Since(start))
	if !ok {
		return Address{}, ErrNoHealthyUpstream
	}
	return addr, nil
}

// pick selects a healthy address from one generation. It never
// returns an address known to be bad: error-address hits stay zero
// because known-bad entries are skipped, not returned.
func (r *Resolver) pick(s *snapshot, useNew bool) (Address, bool, bool) {
	g := s.new
	if !useNew {
		g = s.old
	}
	if g == nil || len(g.Addrs) == 0 {
		return Address{}, false, false
	}
	r.mu.Lock()
	start := r.rng.Intn(len(g.Addrs))
	r.mu.Unlock()
	for i := 0; i < len(g.Addrs); i++ {
		a := g.Addrs[(start+i)%len(g.Addrs)]
		if s.healthy(a.Key()) {
			return a, false, true
		}
	}
	return Address{}, false, false
}

// rolloutLoop gradually shifts weight to the new generation and
// retires the old one after the grace period at zero weight.
func (r *Resolver) rolloutLoop() {
	defer close(r.stopped)
	t := time.NewTicker(r.cfg.RolloutInterval)
	defer t.Stop()
	for {
		select {
		case <-r.stopCh:
			return
		case <-t.C:
			r.stepRollout()
		}
	}
}

func (r *Resolver) stepRollout() {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.snap.Load()
	if s.old == nil {
		return
	}
	w := s.newWeight + r.cfg.RolloutStep
	if w < 1 {
		r.snap.Store(&snapshot{old: s.old, new: s.new, newWeight: w, health: s.health})
		return
	}
	// Weight fully on the new generation; old set still installed
	// (parallel window) until the retire grace elapses.
	if r.zeroSince.IsZero() {
		r.zeroSince = time.Now()
		r.snap.Store(&snapshot{old: s.old, new: s.new, newWeight: 1, health: s.health})
		return
	}
	if time.Since(r.zeroSince) >= r.cfg.RetireGrace {
		r.snap.Store(&snapshot{new: s.new, newWeight: 1, health: s.health})
		r.zeroSince = time.Time{}
	}
}

// applyHealth swaps in a new health map (called by the checker).
func (r *Resolver) applyHealth(health map[string]bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.snap.Load()
	r.snap.Store(&snapshot{old: s.old, new: s.new, newWeight: s.newWeight, health: health})
}

// Generations returns the currently served generation IDs (old, new)
// and the new-generation weight; used by tests and the demo.
func (r *Resolver) Generations() (oldID, newID uint64, newWeight float64) {
	s := r.snap.Load()
	if s.old != nil {
		oldID = s.old.ID
	}
	if s.new != nil {
		newID = s.new.ID
	}
	return oldID, newID, s.newWeight
}

// Close stops background loops.
func (r *Resolver) Close() {
	close(r.stopCh)
	<-r.stopped
}
