// Package lease implements the gateway connection-lease manager with online
// reclamation. A lease owns one unit of gateway capacity for one client
// session. Leases move through a single CAS-guarded state machine so that
// every lease is reclaimed exactly once and capacity is released exactly
// once.
package lease

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// State is the lease lifecycle state.
type State int32

const (
	// StateActive means the lease is serving a live session and occupies capacity.
	StateActive State = iota
	// StateReclaiming means the CAS winner is running cleanup.
	StateReclaiming
	// StateReclaimed is the terminal state: indexes removed and slot released.
	StateReclaimed
)

func (s State) String() string {
	switch s {
	case StateActive:
		return "active"
	case StateReclaiming:
		return "reclaiming"
	case StateReclaimed:
		return "reclaimed"
	default:
		return "unknown"
	}
}

// Reason explains why a lease was reclaimed.
type Reason string

const (
	// ReasonHalfClose: transport reported a client half-close (read EOF/FIN).
	ReasonHalfClose Reason = "half_close"
	// ReasonReplaced: a newer connection for the same client replaced this lease.
	ReasonReplaced Reason = "reconnect_replaced"
	// ReasonIdle: no activity for IdleTimeout, detected by sweep or read deadline.
	ReasonIdle Reason = "idle_timeout"
	// ReasonClosed: transport errored or the session ended locally.
	ReasonClosed Reason = "closed"
	// ReasonShutdown: manager/gateway shutdown drained the lease.
	ReasonShutdown Reason = "shutdown"
)

// Transport is the minimal connection surface the manager needs. Real TCP
// connections and in-memory fakes both satisfy it.
type Transport interface {
	Close() error
}

// Sentinel errors returned by the manager.
var (
	ErrLeaseNotFound  = errors.New("lease: lease not found")
	ErrStaleFence     = errors.New("lease: stale fencing generation")
	ErrLeaseNotActive = errors.New("lease: lease is not active")
	ErrCapacityFull   = errors.New("lease: capacity full and admission timeout elapsed")
	ErrBurstThrottled = errors.New("lease: burst limiter rejected acquisition")
	ErrManagerClosed  = errors.New("lease: manager is closed")
	ErrClientConflict = errors.New("lease: concurrent reconnect for client")
)

// Lease is one capacity grant for one client generation.
type Lease struct {
	id       uint64
	clientID string
	// fence is the per-client generation. A reconnect creates a lease with
	// fence+1; callbacks carrying an old fence are rejected, which prevents
	// an old connection teardown from reclaiming the healthy replacement.
	fence uint64

	state       atomic.Int32
	reason      atomic.Value // Reason
	createdAt   time.Time
	lastActive  atomic.Int64 // unix nanos
	reclaimAt   atomic.Int64 // unix nanos, CAS win instant
	reclaimedAt atomic.Int64 // unix nanos, cleanup completion instant
	halfClosed  atomic.Bool

	transport Transport

	// activityMu serializes Touch against the idle sweep decision so the
	// idle check and the Active->Reclaiming CAS are linearized.
	activityMu sync.Mutex

	// capacityOnce guarantees the capacity slot is released at most once.
	capacityOnce sync.Once
	// transferSlot marks that this lease's slot was handed to a replacement
	// lease instead of being returned to the semaphore.
	transferSlot atomic.Bool
}

// ID returns the globally unique lease id.
func (l *Lease) ID() uint64 { return l.id }

// ClientID returns the stable client identity.
func (l *Lease) ClientID() string { return l.clientID }

// Fence returns the per-client generation of this lease.
func (l *Lease) Fence() uint64 { return l.fence }

// State returns the current lifecycle state.
func (l *Lease) State() State { return State(l.state.Load()) }

// Reason returns the reclaim reason, or empty while active.
func (l *Lease) Reason() Reason {
	if v := l.reason.Load(); v != nil {
		return v.(Reason)
	}
	return ""
}

// CreatedAt returns lease creation time.
func (l *Lease) CreatedAt() time.Time { return l.createdAt }

// LastActive returns the last activity time.
func (l *Lease) LastActive() time.Time {
	return time.Unix(0, l.lastActive.Load())
}

// HalfClosed reports whether a half-close was observed.
func (l *Lease) HalfClosed() bool { return l.halfClosed.Load() }

// MarkHalfClosed records the transport half-close signal.
func (l *Lease) MarkHalfClosed() { l.halfClosed.Store(true) }

// Touch records client activity. Healthy long-lived sessions call this on
// every read/heartbeat; it never resurrects a lease that is already leaving.
func (l *Lease) Touch(now time.Time) {
	l.activityMu.Lock()
	defer l.activityMu.Unlock()
	if l.state.Load() == int32(StateActive) {
		l.lastActive.Store(now.UnixNano())
	}
}

func (l *Lease) casState(old, new State) bool {
	return l.state.CompareAndSwap(int32(old), int32(new))
}

func (l *Lease) closeTransport() {
	if l.transport != nil {
		_ = l.transport.Close()
	}
}
