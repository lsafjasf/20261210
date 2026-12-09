package lease

import (
	"context"
	"fmt"
	"time"
)

// Reclaim explicitly reclaims lease id after verifying fence. A missing lease
// is an idempotent no-op from the caller's perspective; a stale fence is
// rejected and counted, and never mutates any lease.
func (m *Manager) Reclaim(id uint64, fence uint64, reason Reason) error {
	l, ok := m.Lease(id)
	if !ok {
		return ErrLeaseNotFound
	}
	if fence != 0 && l.fence != fence {
		m.metrics.FenceRejected.Add(1)
		return ErrStaleFence
	}
	return m.beginReclaim(l, reason, m.Now())
}

// ReclaimClient reclaims the current lease of clientID only when fence matches
// the current generation. Session callbacks for an old generation use this to
// avoid killing a healthy replacement ("erroneous reclamation" prevention).
func (m *Manager) ReclaimClient(clientID string, fence uint64, reason Reason) error {
	m.mu.RLock()
	l := m.byClient[clientID]
	m.mu.RUnlock()
	if l == nil {
		return ErrLeaseNotFound
	}
	if fence != 0 && l.fence != fence {
		m.metrics.FenceRejected.Add(1)
		return ErrStaleFence
	}
	return m.beginReclaim(l, reason, m.Now())
}

// HandleHalfClose records the FIN/EOF signal and reclaims the lease via the
// fast event-driven path.
func (m *Manager) HandleHalfClose(id uint64, fence uint64) error {
	if l, ok := m.Lease(id); ok {
		l.MarkHalfClosed()
	}
	return m.Reclaim(id, fence, ReasonHalfClose)
}

// beginReclaim is the single CAS entry point for all reclaim reasons. Only the
// CAS winner runs cleanup, so reclamation is exactly-once.
func (m *Manager) beginReclaim(l *Lease, reason Reason, now time.Time) error {
	if !l.casState(StateActive, StateReclaiming) {
		return ErrLeaseNotActive
	}
	l.reason.Store(string(reason))
	l.reclaimAt.Store(now.UnixNano())
	m.completeReclaim(l, reason, now)
	return nil
}

// replaceLease fences the old generation and installs the replacement in the
// same index update. The old lease's capacity slot is transferred to the new
// lease (no semaphore drain/send), guaranteeing reconnect succeeds even when
// the gateway is at capacity and no other slot is freed.
func (m *Manager) replaceLease(ctx context.Context, old *Lease, clientID string, tr Transport, start time.Time) (*Lease, error) {
	now := m.Now()
	if !old.casState(StateActive, StateReclaiming) {
		// An event-driven reclaim won the race; acquire a fresh slot instead.
		return m.acquireFresh(ctx, clientID, tr, start)
	}
	old.reason.Store(string(ReasonReplaced))
	old.reclaimAt.Store(now.UnixNano())
	old.transferSlot.Store(true)

	fence := old.fence + 1
	m.mu.Lock()
	nl := m.newLeaseLocked(clientID, tr, fence)
	m.byID[nl.id] = nl
	m.byClient[clientID] = nl
	m.mu.Unlock()

	m.completeReclaim(old, ReasonReplaced, now)
	m.recordAcquireSuccess(start, nl)
	return nl, nil
}

// Sweep scans active leases and reclaims those silent for at least IdleTimeout.
// It returns the number of reclaimed leases.
func (m *Manager) Sweep(now time.Time) int {
	m.mu.RLock()
	candidates := make([]*Lease, 0, len(m.byID))
	for _, l := range m.byID {
		if l.State() == StateActive {
			candidates = append(candidates, l)
		}
	}
	m.mu.RUnlock()

	reclaimed := 0
	for _, l := range candidates {
		if m.reclaimIfIdle(l, now) {
			reclaimed++
		}
	}
	return reclaimed
}

func (m *Manager) reclaimIfIdle(l *Lease, now time.Time) bool {
	l.activityMu.Lock()
	idleFor := now.Sub(time.Unix(0, l.lastActive.Load()))
	if idleFor < m.cfg.IdleTimeout || l.State() != StateActive {
		l.activityMu.Unlock()
		return false
	}
	if !l.casState(StateActive, StateReclaiming) {
		l.activityMu.Unlock()
		return false
	}
	l.activityMu.Unlock()

	l.reason.Store(string(ReasonIdle))
	l.reclaimAt.Store(now.UnixNano())
	m.metrics.SweepCandidates.Add(1)
	m.completeReclaim(l, ReasonIdle, now)
	return true
}

// completeReclaim performs the idempotent cleanup for the CAS winner: close
// transport, unindex, release the capacity slot exactly once, publish the
// terminal state and the audit event.
func (m *Manager) completeReclaim(l *Lease, reason Reason, trigger time.Time) {
	l.closeTransport()

	m.mu.Lock()
	if cur := m.byClient[l.clientID]; cur == l {
		delete(m.byClient, l.clientID)
	}
	delete(m.byID, l.id)
	m.mu.Unlock()

	m.releaseCapacity(l)

	completed := m.Now()
	l.reclaimedAt.Store(completed.UnixNano())
	l.state.Store(int32(StateReclaimed))

	latency := completed.Sub(trigger)
	m.metrics.ReclaimTotal.Add(1)
	if idx := reasonIndex(reason); idx >= 0 {
		m.metrics.ReclaimByReason[idx].Add(1)
	}
	m.metrics.ReclaimLatency.Record(latency)
	if latency > m.cfg.ReclaimSLA {
		m.metrics.ReclaimSLAExceed.Add(1)
	}

	m.emit(Event{
		Type:            EventReclaimed,
		LeaseID:         l.id,
		ClientID:        l.clientID,
		Fence:           l.fence,
		Reason:          reason,
		State:           StateReclaimed,
		TriggeredAt:     trigger,
		CompletedAt:     completed,
		ReclaimLatency:  latency,
		TransportClosed: true,
	})
}

func (m *Manager) releaseCapacity(l *Lease) {
	l.capacityOnce.Do(func() {
		if l.transferSlot.Load() {
			// Slot moved to the replacement lease; its own cleanup drains it.
			return
		}
		select {
		case <-m.sem:
		default:
			// A missing token here means an accounting bug; CheckIndexes /
			// VerifyQuiescent surfaces it as a leaked slot.
		}
	})
}

// Close stops the sweep and synchronously drains every remaining lease. After
// Close returns, no lease, client index entry or capacity token may remain.
func (m *Manager) Close(ctx context.Context) error {
	if !m.closed.CompareAndSwap(false, true) {
		return nil
	}
	m.stopOnce.Do(func() { close(m.stopCh) })

	waitDone := make(chan struct{})
	go func() {
		m.wg.Wait()
		close(waitDone)
	}()
	select {
	case <-waitDone:
	case <-ctx.Done():
	}

	// Drain until the index and semaphore are quiescent. A concurrent Acquire
	// that passed the closed check may insert between a snapshot and the
	// verify, so retry a bounded number of times instead of reporting a
	// dangling state.
	for attempt := 0; attempt < 500; attempt++ {
		m.drainRemaining()
		if err := m.VerifyQuiescent(); err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Millisecond):
		}
	}
	return m.VerifyQuiescent()
}

// drainRemaining synchronously reclaims every lease currently in the index.
func (m *Manager) drainRemaining() {
	m.mu.RLock()
	batch := make([]*Lease, 0, len(m.byID))
	for _, l := range m.byID {
		batch = append(batch, l)
	}
	m.mu.RUnlock()
	for _, l := range batch {
		if l.State() == StateActive {
			_ = m.beginReclaim(l, ReasonShutdown, m.Now())
		}
	}
}

// VerifyQuiescent asserts zero dangling state after a drain.
func (m *Manager) VerifyQuiescent() error {
	m.mu.RLock()
	idCount := len(m.byID)
	clientCount := len(m.byClient)
	m.mu.RUnlock()
	slots := len(m.sem)
	if idCount != 0 || clientCount != 0 || slots != 0 {
		return fmt.Errorf("lease: dangling state after drain: leases=%d clients=%d slots=%d",
			idCount, clientCount, slots)
	}
	return nil
}

// CheckIndexes validates that every client index entry points at the lease in
// the id index and that ids match keys. It is safe to call while running.
func (m *Manager) CheckIndexes() error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for cid, l := range m.byClient {
		cur, ok := m.byID[l.id]
		if !ok || cur != l {
			return fmt.Errorf("lease: client index %q points at missing lease %d", cid, l.id)
		}
		if l.clientID != cid {
			return fmt.Errorf("lease: client index key %q != lease client %q", cid, l.clientID)
		}
	}
	for id, l := range m.byID {
		if l.id != id {
			return fmt.Errorf("lease: id map key %d != lease id %d", id, l.id)
		}
	}
	return nil
}
