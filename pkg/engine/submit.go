package engine

import (
	"context"
	"fmt"
	"runtime/debug"
	"time"
)

// RegisterOwner creates an ownership scope. Every unit must be attributed to
// a registered owner, so unattributed execution is impossible by construction.
func (e *Engine) RegisterOwner(id string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return errEngineClosed
	}
	if _, ok := e.owners[id]; ok {
		return fmt.Errorf("%w: %s", errOwnerExists, id)
	}
	ctx, cancel := context.WithCancel(e.rootCtx)
	e.owners[id] = &owner{id: id, ctx: ctx, cancel: cancel, units: make(map[uint64]struct{})}
	return nil
}

// SubmitOptions attributes a work item within the lineage graph.
type SubmitOptions struct {
	OwnerID  string
	ParentID uint64 // optional; 0 for a top-level unit
	Name     string
	Kind     UnitKind
}

// Submit enqueues a work function under an explicit owner. block=true waits
// for queue capacity (or engine shutdown); block=false returns ErrRejected
// when saturated. It returns the tracked unit handle.
func (e *Engine) Submit(ctx context.Context, opt SubmitOptions, fn func(context.Context) error, block bool) (*Unit, error) {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil, errEngineClosed
	}
	ow, ok := e.owners[opt.OwnerID]
	if !ok {
		e.mu.Unlock()
		return nil, fmt.Errorf("%w: %s", errOwnerUnknown, opt.OwnerID)
	}
	if ow.retired {
		e.mu.Unlock()
		return nil, fmt.Errorf("%w: %s", errOwnerRetired, opt.OwnerID)
	}
	if opt.ParentID != 0 {
		parent, ok := e.units[opt.ParentID]
		if !ok {
			e.mu.Unlock()
			return nil, fmt.Errorf("%w: id=%d", errParentUnknown, opt.ParentID)
		}
		if parent.State == StateDone {
			e.mu.Unlock()
			return nil, fmt.Errorf("%w: id=%d", errParentFinished, opt.ParentID)
		}
	}

	e.nextID++
	unitCtx, cancel := context.WithCancel(ow.ctx)
	u := &Unit{
		ID:        e.nextID,
		OwnerID:   opt.OwnerID,
		ParentID:  opt.ParentID,
		Name:      opt.Name,
		Submitted: time.Now(),
		State:     StatePending,
		ctx:       unitCtx,
		cancel:    cancel,
		work:      fn,
		kind:      opt.Kind,
	}
	e.units[u.ID] = u
	ow.units[u.ID] = struct{}{}
	e.metrics.submitted.Add(1)
	e.mu.Unlock()

	if block {
		select {
		case e.work <- u:
		case <-ctx.Done():
			e.finalize(u, ctx.Err())
			return nil, ctx.Err()
		case <-e.rootCtx.Done():
			e.finalize(u, errEngineClosed)
			return nil, errEngineClosed
		}
	} else {
		select {
		case e.work <- u:
		default:
			if e.cfg.InlineOnSaturate {
				e.runInline(u, fn)
				return u, nil
			}
			e.reject(u)
			return nil, ErrRejected
		}
	}

	return u, nil
}

// Spawn creates a child unit under the same owner as parent, enabling
// lineage-tracked fan-out from inside a running work function.
func (e *Engine) Spawn(ctx context.Context, parent *Unit, name string, fn func(context.Context) error, block bool) (*Unit, error) {
	return e.Submit(ctx, SubmitOptions{OwnerID: parent.OwnerID, ParentID: parent.ID, Name: name}, fn, block)
}

func (e *Engine) worker(id int) {
	defer e.wg.Done()
	for {
		select {
		case u := <-e.work:
			e.execute(u, u.work)
		case <-e.rootCtx.Done():
			return
		}
	}
}

func (e *Engine) runInline(u *Unit, fn func(context.Context) error) {
	e.metrics.inlineRan.Add(1)
	e.execute(u, fn)
}

func (e *Engine) execute(u *Unit, fn func(context.Context) error) {
	e.mu.Lock()
	if u.State == StateDone {
		e.mu.Unlock()
		return
	}
	if u.State == StateOrphan {
		// Owner retired while the unit was queued: never run its work.
		e.mu.Unlock()
		e.finalize(u, u.ctx.Err())
		return
	}
	u.State = StateRunning
	u.Started = time.Now()
	e.mu.Unlock()

	e.metrics.running.Add(1)
	var err error
	execStart := time.Now()
	func() {
		defer func() {
			if r := recover(); r != nil {
				err = fmt.Errorf("engine: unit %d panicked: %v", u.ID, r)
				_ = debug.Stack()
			}
		}()
		err = fn(u.ctx)
	}()
	e.metrics.running.Add(-1)

	execDuration := time.Since(execStart)
	if u.kind == UnitKindRequest {
		e.execHist.observe(execDuration)
		e.hist.observe(time.Since(u.Submitted))
		e.waitHist.observe(u.Started.Sub(u.Submitted))
	}
	e.finalize(u, err)
}

// finalize marks a unit done, records the outcome and prunes lineage edges.
func (e *Engine) finalize(u *Unit, err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if u.State == StateDone {
		return
	}
	wasOrphan := u.State == StateOrphan
	u.State = StateDone
	u.Finished = time.Now()
	u.Err = err
	if u.Started.IsZero() {
		u.Started = u.Finished
	}
	u.cancel()

	e.metrics.completed.Add(1)
	if wasOrphan {
		e.metrics.orphansReclaimed.Add(1)
		e.reap.reclaimed(u)
	}
	if ow, ok := e.owners[u.OwnerID]; ok {
		delete(ow.units, u.ID)
	}
}

// reject terminates a unit that never entered the pool, so rejected work is
// kept distinct from completed work in the metrics.
func (e *Engine) reject(u *Unit) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if u.State == StateDone {
		return
	}
	u.State = StateDone
	u.Finished = time.Now()
	u.Started = u.Finished
	u.Err = ErrRejected
	u.cancel()
	e.metrics.rejected.Add(1)
	if ow, ok := e.owners[u.OwnerID]; ok {
		delete(ow.units, u.ID)
	}
}
