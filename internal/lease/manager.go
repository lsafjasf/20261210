package lease

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// Manager owns the lease index, capacity accounting and online reclamation.
type Manager struct {
	cfg     Config
	clock   Clock
	metrics *Metrics
	limiter *TokenBucket

	// sem is the capacity semaphore: a send occupies one slot, a receive
	// returns it. len(sem) is the number of currently occupied slots.
	sem chan struct{}

	mu       sync.RWMutex
	byID     map[uint64]*Lease
	byClient map[string]*Lease

	nextID atomic.Uint64

	stopCh   chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
	closed   atomic.Bool
}

// NewManager creates a manager from cfg (defaults applied for zero fields).
func NewManager(cfg Config) *Manager {
	cfg.withDefaults()
	m := &Manager{
		cfg:      cfg,
		clock:    cfg.Clock,
		metrics:  cfg.Metrics,
		limiter:  NewTokenBucket(cfg.BurstRate, cfg.BurstCapacity, cfg.Clock),
		sem:      make(chan struct{}, cfg.MaxLeases),
		byID:     make(map[uint64]*Lease),
		byClient: make(map[string]*Lease),
		stopCh:   make(chan struct{}),
	}
	return m
}

// Config returns the resolved configuration (read-only copy).
func (m *Manager) Config() Config { return m.cfg }

// Metrics returns the metrics registry.
func (m *Manager) Metrics() *Metrics { return m.metrics }

// Limiter exposes the burst bucket (diagnostics/tests).
func (m *Manager) Limiter() *TokenBucket { return m.limiter }

// Now returns the manager clock time.
func (m *Manager) Now() time.Time { return m.clock.Now() }

// Lease looks up a live lease by id.
func (m *Manager) Lease(id uint64) (*Lease, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	l, ok := m.byID[id]
	return l, ok
}

// LeaseByClient returns the current lease for a client.
func (m *Manager) LeaseByClient(clientID string) (*Lease, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	l, ok := m.byClient[clientID]
	return l, ok
}

// LeaseCount returns the number of leases still in the index.
func (m *Manager) LeaseCount() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.byID)
}

// ClientCount returns the number of clients with a current lease.
func (m *Manager) ClientCount() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.byClient)
}

// SlotUsage returns occupied capacity slots (semaphore length).
func (m *Manager) SlotUsage() int { return len(m.sem) }

// Capacity returns MaxLeases.
func (m *Manager) Capacity() int { return m.cfg.MaxLeases }

// Acquire grants a lease for clientID bound to tr. If the client already has
// an active lease (duplicate reconnect), the old generation is fenced and
// reclaimed and its capacity slot is transferred to the new lease, so a
// reconnect never needs a free slot and never leaks capacity.
//
// On capacity exhaustion it waits up to Config.AdmissionTimeout for a slot
// freed by online reclamation. Burst shaping is applied first.
func (m *Manager) Acquire(ctx context.Context, clientID string, tr Transport) (*Lease, error) {
	if clientID == "" {
		return nil, errors.New("lease: empty client id")
	}
	if m.closed.Load() {
		return nil, ErrManagerClosed
	}
	start := m.Now()
	m.metrics.AcquireTotal.Add(1)

	if err := m.limiter.Wait(ctx); err != nil {
		m.metrics.AcquireRejected.Add(1)
		m.metrics.BurstThrottled.Add(1)
		m.metrics.AcquireLatency.Record(m.Now().Sub(start))
		return nil, ErrBurstThrottled
	}

	m.mu.RLock()
	old := m.byClient[clientID]
	m.mu.RUnlock()
	if old != nil && old.State() == StateActive {
		return m.replaceLease(ctx, old, clientID, tr, start)
	}

	return m.acquireFresh(ctx, clientID, tr, start)
}

// acquireFresh takes a capacity slot and inserts a new lease. It re-checks
// the client index after the slot wait and converts a same-client race into a
// replacement, returning the spare slot in that case.
func (m *Manager) acquireFresh(ctx context.Context, clientID string, tr Transport, start time.Time) (*Lease, error) {
	if err := m.waitSlot(ctx, start); err != nil {
		return nil, err
	}

	m.mu.Lock()
	if old := m.byClient[clientID]; old != nil && old.State() == StateActive {
		m.mu.Unlock()
		m.returnSlot()
		return m.replaceLease(ctx, old, clientID, tr, start)
	}
	fence := uint64(1)
	if old := m.byClient[clientID]; old != nil {
		fence = old.fence + 1
	}
	l := m.newLeaseLocked(clientID, tr, fence)
	m.byID[l.id] = l
	m.byClient[clientID] = l
	m.mu.Unlock()

	m.recordAcquireSuccess(start, l)
	return l, nil
}

// waitSlot sends into the capacity semaphore, bounded by AdmissionTimeout and
// ctx. The call is intentionally outside m.mu so reclamation can drain slots.
func (m *Manager) waitSlot(ctx context.Context, start time.Time) error {
	timeout := m.cfg.AdmissionTimeout
	if deadline, ok := ctx.Deadline(); ok {
		remaining := time.Until(deadline)
		if remaining < timeout {
			timeout = remaining
		}
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case m.sem <- struct{}{}:
		return nil
	case <-ctx.Done():
		m.metrics.AcquireRejected.Add(1)
		m.metrics.AcquireLatency.Record(m.Now().Sub(start))
		return ctx.Err()
	case <-timer.C:
		m.metrics.AcquireRejected.Add(1)
		m.metrics.AdmissionTimeout.Add(1)
		m.metrics.AcquireLatency.Record(m.Now().Sub(start))
		return ErrCapacityFull
	}
}

func (m *Manager) returnSlot() {
	select {
	case <-m.sem:
	default:
		// Should never happen: every waitSlot success owns one token.
	}
}

func (m *Manager) newLeaseLocked(clientID string, tr Transport, fence uint64) *Lease {
	id := m.nextID.Add(1)
	now := m.Now()
	l := &Lease{
		id:        id,
		clientID:  clientID,
		fence:     fence,
		createdAt: now,
		transport: tr,
	}
	l.state.Store(int32(StateActive))
	l.lastActive.Store(now.UnixNano())
	return l
}

func (m *Manager) recordAcquireSuccess(start time.Time, l *Lease) {
	m.metrics.AcquireSuccess.Add(1)
	m.metrics.AcquireLatency.Record(m.Now().Sub(start))
	m.emit(Event{
		Type:        EventAcquired,
		LeaseID:     l.id,
		ClientID:    l.clientID,
		Fence:       l.fence,
		State:       StateActive,
		TriggeredAt: l.createdAt,
		CompletedAt: l.createdAt,
	})
}

func (m *Manager) emit(ev Event) {
	if m.cfg.OnEvent != nil {
		m.cfg.OnEvent(ev)
	}
}

// Start launches the periodic idle sweep in online mode. It is idempotent.
func (m *Manager) Start(ctx context.Context) {
	if m.cfg.Mode != ModeOnline {
		return
	}
	m.wg.Add(1)
	go m.sweepLoop(ctx)
}

func (m *Manager) sweepLoop(ctx context.Context) {
	defer m.wg.Done()
	interval := m.cfg.SweepInterval
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-m.stopCh:
			return
		case <-ticker.C:
			m.metrics.SweepRuns.Add(1)
			m.Sweep(m.Now())
		}
	}
}

// Wait blocks until background sweep goroutines stop.
func (m *Manager) Wait() { m.wg.Wait() }
