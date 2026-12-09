package sim

import (
	"fmt"
	"sync"
	"time"

	"github.com/lsafjasf/20261210/internal/lease"
)

type acquiredRecord struct {
	ev lease.Event
}

// Ledger records the manager event stream plus scenario ground truth and
// cross-checks every reclaim against it.
type Ledger struct {
	mu sync.Mutex

	acquired  map[uint64]lease.Event
	reclaimed map[uint64]lease.Event
	order     []uint64

	halfSignals map[uint64]time.Time
	touches     map[uint64]time.Time
	pairs       map[uint64]uint64 // old lease id -> replacement lease id
	protected   map[uint64]bool   // leases that must survive until shutdown

	shutdownAt time.Time

	violations []string
}

func NewLedger() *Ledger {
	return &Ledger{
		acquired:    make(map[uint64]lease.Event),
		reclaimed:   make(map[uint64]lease.Event),
		halfSignals: make(map[uint64]time.Time),
		touches:     make(map[uint64]time.Time),
		pairs:       make(map[uint64]uint64),
		protected:   make(map[uint64]bool),
	}
}

func (l *Ledger) OnEvent(ev lease.Event) {
	l.mu.Lock()
	defer l.mu.Unlock()
	switch ev.Type {
	case lease.EventAcquired:
		l.acquired[ev.LeaseID] = ev
	case lease.EventReclaimed:
		if _, dup := l.reclaimed[ev.LeaseID]; dup {
			l.violations = append(l.violations, fmt.Sprintf("lease %d reclaimed twice", ev.LeaseID))
		}
		l.reclaimed[ev.LeaseID] = ev
		l.order = append(l.order, ev.LeaseID)
	}
}

func (l *Ledger) MarkHalfClose(id uint64, at time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.halfSignals[id] = at
}

func (l *Ledger) MarkTouch(id uint64, at time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.touches[id] = at
}

func (l *Ledger) RecordReplacement(oldID, newID uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.pairs[oldID] = newID
}

func (l *Ledger) MarkProtected(id uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.protected[id] = true
}

func (l *Ledger) MarkShutdown(at time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.shutdownAt = at
}

// Audit runs all ground-truth cross checks and returns violation descriptions.
func (l *Ledger) Audit(idleTimeout, sla time.Duration) []string {
	l.mu.Lock()
	defer l.mu.Unlock()

	for id, ev := range l.reclaimed {
		if _, ok := l.acquired[id]; !ok {
			l.violations = append(l.violations, fmt.Sprintf("reclaim event for unknown lease %d", id))
		}
		if ev.ReclaimLatency > sla {
			l.violations = append(l.violations, fmt.Sprintf("lease %d reclaim latency %s exceeds SLA %s", id, ev.ReclaimLatency, sla))
		}

		switch ev.Reason {
		case lease.ReasonHalfClose:
			sig, ok := l.halfSignals[id]
			if !ok {
				l.violations = append(l.violations, fmt.Sprintf("lease %d half_close reclaim without half-close signal", id))
			} else if ev.TriggeredAt.Before(sig.Add(-time.Millisecond)) {
				l.violations = append(l.violations, fmt.Sprintf("lease %d half_close reclaim before signal", id))
			}
		case lease.ReasonReplaced:
			newID, ok := l.pairs[id]
			if !ok {
				l.violations = append(l.violations, fmt.Sprintf("lease %d reconnect_replaced without recorded replacement", id))
				continue
			}
			newEv, ok := l.acquired[newID]
			if !ok || newEv.ClientID != ev.ClientID || newEv.Fence != ev.Fence+1 {
				l.violations = append(l.violations, fmt.Sprintf("lease %d replacement generation mismatch -> %d", id, newID))
			}
		case lease.ReasonIdle:
			last, ok := l.touches[id]
			if !ok {
				// Leases never touched after creation are audited against birth time.
				if acq, exists := l.acquired[id]; exists {
					last = acq.TriggeredAt
				} else {
					l.violations = append(l.violations, fmt.Sprintf("idle lease %d has no activity baseline", id))
					continue
				}
			}
			if gap := ev.TriggeredAt.Sub(last); gap < idleTimeout-time.Millisecond {
				l.violations = append(l.violations, fmt.Sprintf("lease %d idle reclaim after only %s (timeout %s)", id, gap, idleTimeout))
			}
			if endToEnd := ev.CompletedAt.Sub(last); endToEnd > sla {
				l.violations = append(l.violations, fmt.Sprintf("lease %d silence-to-reclaim %s exceeds %s", id, endToEnd, sla))
			}
		case lease.ReasonShutdown:
			if !l.shutdownAt.IsZero() && ev.TriggeredAt.Before(l.shutdownAt.Add(-time.Millisecond)) {
				l.violations = append(l.violations, fmt.Sprintf("lease %d shutdown reclaim before shutdown start", id))
			}
		case lease.ReasonClosed:
			// Scenario does not emit explicit closed reclaims except stale probes
			// which must be rejected before producing events.
			l.violations = append(l.violations, fmt.Sprintf("unexpected closed-reason event for lease %d", id))
		}

		if l.protected[id] && ev.Reason != lease.ReasonShutdown {
			l.violations = append(l.violations, fmt.Sprintf("protected healthy lease %d reclaimed early as %s", id, ev.Reason))
		}
	}

	for id := range l.acquired {
		if _, ok := l.reclaimed[id]; !ok {
			l.violations = append(l.violations, fmt.Sprintf("dangling lease %d (%s): acquired but never reclaimed",
				id, l.acquired[id].ClientID))
		}
	}
	return append([]string(nil), l.violations...)
}

func (l *Ledger) Counts() (acquired, reclaimed int64, byReason map[lease.Reason]int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	byReason = make(map[lease.Reason]int64)
	for _, ev := range l.reclaimed {
		byReason[ev.Reason]++
	}
	return int64(len(l.acquired)), int64(len(l.reclaimed)), byReason
}
