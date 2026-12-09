package engine

import (
	"context"
	"sync"
	"time"
)

// reaper enforces bounded reclamation: every orphaned unit has a deadline of
// orphanTime + grace. Cooperative work exits on context cancellation; units
// that ignore cancellation past the deadline are counted as stuck violations
// rather than leaking silently.
type reaper struct {
	engine   *Engine
	interval time.Duration
	grace    time.Duration

	mu        sync.Mutex
	deadlines map[uint64]time.Time
}

func newReaper(e *Engine, interval, grace time.Duration) *reaper {
	return &reaper{
		engine:    e,
		interval:  interval,
		grace:     grace,
		deadlines: make(map[uint64]time.Time),
	}
}

func (r *reaper) watch(u *Unit, orphanAt time.Time) {
	deadline := orphanAt.Add(r.grace)
	r.mu.Lock()
	r.deadlines[u.ID] = deadline
	r.mu.Unlock()
}

// reclaimed is invoked when an orphaned unit reaches terminal state. It
// records the actual orphan-to-reclaim delay against the 30s bound.
func (r *reaper) reclaimed(u *Unit) {
	r.mu.Lock()
	_, watched := r.deadlines[u.ID]
	delete(r.deadlines, u.ID)
	r.mu.Unlock()
	if watched && !u.OrphanAt.IsZero() {
		r.engine.reclaimHist.observeReclaim(time.Since(u.OrphanAt))
	}
}

func (r *reaper) run(ctx context.Context) {
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			r.scan()
		case <-ctx.Done():
			r.scan()
			return
		}
	}
}

func (r *reaper) scan() {
	now := time.Now()
	r.mu.Lock()
	expired := make([]uint64, 0)
	for id, deadline := range r.deadlines {
		if now.After(deadline) {
			expired = append(expired, id)
		}
	}
	r.mu.Unlock()
	if len(expired) == 0 {
		return
	}

	e := r.engine
	for _, id := range expired {
		e.mu.RLock()
		u := e.units[id]
		done := u != nil && u.State == StateDone
		e.mu.RUnlock()

		r.mu.Lock()
		delete(r.deadlines, id)
		r.mu.Unlock()

		if !done && u != nil {
			// Deadline breached: the work ignored cancellation. Surface it
			// explicitly so "zero detached threads" stays testable.
			e.metrics.reapDeadlineMissed.Add(1)
			e.metrics.stuck.Add(1)
		}
	}
}

// outstandingOrphans returns how many watched orphans have not yet been
// reclaimed; used by the lineage view and stress assertions.
func (r *reaper) outstandingOrphans() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.deadlines)
}
