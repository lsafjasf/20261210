package resolver

import (
	"sync"
	"time"
)

// Prober reports whether an address is currently healthy. It is
// injected so tests can simulate failures deterministically.
type Prober interface {
	Probe(a Address) bool
}

// HealthChecker actively probes every address carried by either live
// generation. A healthy->unhealthy transition is reflected in the
// shared snapshot within at most one check interval, which is how the
// <=5s stale-convergence SLO is met.
type HealthChecker struct {
	resolver *Resolver
	prober   Prober
	interval time.Duration

	mu         sync.Mutex
	firstBadAt map[string]time.Time
	knownBad   map[string]bool

	stopCh  chan struct{}
	stopped chan struct{}
}

// NewHealthChecker starts probing. interval must be comfortably below
// the 5s convergence budget (probe latency included).
func NewHealthChecker(r *Resolver, p Prober, interval time.Duration) *HealthChecker {
	h := &HealthChecker{
		resolver:   r,
		prober:     p,
		interval:   interval,
		firstBadAt: map[string]time.Time{},
		knownBad:   map[string]bool{},
		stopCh:     make(chan struct{}),
		stopped:    make(chan struct{}),
	}
	go h.loop()
	return h
}

func (h *HealthChecker) loop() {
	defer close(h.stopped)
	t := time.NewTicker(h.interval)
	defer t.Stop()
	h.checkOnce()
	for {
		select {
		case <-h.stopCh:
			return
		case <-t.C:
			h.checkOnce()
		}
	}
}

func (h *HealthChecker) checkOnce() {
	s := h.resolver.snap.Load()
	addrs := map[string]Address{}
	for _, g := range []*Generation{s.old, s.new} {
		if g == nil {
			continue
		}
		for _, a := range g.Addrs {
			addrs[a.Key()] = a
		}
	}

	now := time.Now()
	health := make(map[string]bool, len(addrs))
	h.mu.Lock()
	for k, a := range addrs {
		ok := h.prober.Probe(a)
		health[k] = ok
		if ok {
			delete(h.firstBadAt, k)
			delete(h.knownBad, k)
			continue
		}
		if _, seen := h.firstBadAt[k]; !seen {
			h.firstBadAt[k] = now
		}
		if !h.knownBad[k] {
			h.knownBad[k] = true
			// Convergence: time from the first observed failure to
			// the moment the address is excluded from serving.
			h.resolver.metrics.recordConvergence(now.Sub(h.firstBadAt[k]))
		}
	}
	// Forget addresses no longer carried by any generation.
	for k := range h.firstBadAt {
		if _, live := addrs[k]; !live {
			delete(h.firstBadAt, k)
			delete(h.knownBad, k)
		}
	}
	h.mu.Unlock()

	h.resolver.applyHealth(health)
}

// Close stops the checker.
func (h *HealthChecker) Close() {
	close(h.stopCh)
	<-h.stopped
}
