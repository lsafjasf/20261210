package engine

import (
	"fmt"
	"time"
)

// RetireOwner cancels the ownership scope. All live units attributed to the
// owner immediately become orphans (their contexts are cancelled), and the
// bounded reaper guarantees they finish within ReapGrace (max 30s). New
// submissions under the owner are rejected afterwards.
func (e *Engine) RetireOwner(id string) error {
	e.mu.Lock()
	ow, ok := e.owners[id]
	if !ok {
		e.mu.Unlock()
		return fmt.Errorf("%w: %s", errOwnerUnknown, id)
	}
	if ow.retired {
		e.mu.Unlock()
		return fmt.Errorf("%w: %s", errOwnerRetired, id)
	}
	now := time.Now()
	ow.retired = true
	ow.retiredAt = now
	live := make([]*Unit, 0, len(ow.units))
	for uid := range ow.units {
		u := e.units[uid]
		if u != nil && u.State != StateDone {
			if u.State != StateOrphan {
				u.State = StateOrphan
				u.OrphanAt = now
			}
			live = append(live, u)
		}
	}
	e.metrics.ownersRetired.Add(1)
	e.metrics.orphansCreated.Add(int64(len(live)))
	e.mu.Unlock()

	// Cancel outside the registry lock; every unit context derives from
	// the owner context, so in-flight work observes cancellation promptly.
	ow.cancel()

	// Hand the orphan set to the reaper for bounded deadline enforcement.
	for _, u := range live {
		e.reap.watch(u, now)
	}
	return nil
}

// Shutdown stops accepting work, cancels every ownership scope and waits for
// the bounded worker pool to drain. It does not wait beyond worker drain;
// misbehaving work that ignores its context is reported as stuck by Stats.
func (e *Engine) Shutdown() {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return
	}
	e.closed = true
	for _, ow := range e.owners {
		if !ow.retired {
			ow.retired = true
			ow.retiredAt = time.Now()
		}
	}
	e.mu.Unlock()

	e.rootCancel()
	e.wg.Wait()

	// Drain any queued units that never reached a worker after root cancel.
	e.mu.Lock()
	for {
		select {
		case u := <-e.work:
			if u.State != StateDone {
				u.State = StateDone
				u.Finished = time.Now()
				if u.Started.IsZero() {
					u.Started = u.Finished
				}
				u.Err = errEngineClosed
				u.cancel()
				e.metrics.completed.Add(1)
			}
		default:
			e.mu.Unlock()
			return
		}
	}
}
