package lease

import (
	"time"
)

// Mode controls how online reclamation runs.
type Mode string

const (
	// ModeOnline combines event-driven reclamation (half-close / reconnect /
	// transport error) with a periodic idle sweep as a safety net.
	ModeOnline Mode = "online"
	// ModeEventOnly disables the periodic sweep; only explicit events reclaim.
	ModeEventOnly Mode = "event_only"
)

// Config tunes the lease manager. Zero values are replaced by DefaultConfig.
type Config struct {
	// MaxLeases is the capacity in concurrent leases.
	MaxLeases int
	// IdleTimeout is how long a lease may stay without Touch before the sweep
	// reclaims it. The end-to-end reclaim SLA must stay below ReclaimSLA.
	IdleTimeout time.Duration
	// SweepInterval is the idle-scan period in online mode.
	SweepInterval time.Duration
	// ReclaimSLA is the maximum allowed trigger-to-completion reclaim time.
	ReclaimSLA time.Duration
	// AdmissionTimeout bounds waiting for a free capacity slot.
	AdmissionTimeout time.Duration
	// BurstRate is the token-bucket replenishment rate (leases/second).
	// <= 0 disables burst shaping.
	BurstRate float64
	// BurstCapacity is the token bucket burst size. <= 0 defaults to BurstRate.
	BurstCapacity float64
	// Mode selects the reclamation strategy.
	Mode Mode
	// Clock injects time. nil uses RealClock.
	Clock Clock
	// Metrics receives counters/histograms. nil creates a fresh set.
	Metrics *Metrics
	// OnEvent, when non-nil, receives every acquired/reclaimed event. It is
	// invoked synchronously on the reclaiming goroutine, so callbacks must be
	// fast and non-blocking.
	OnEvent func(Event)
}

// DefaultConfig returns production-oriented defaults sized for the 100k target.
func DefaultConfig() Config {
	return Config{
		MaxLeases:        100_000,
		IdleTimeout:      3 * time.Second,
		SweepInterval:    200 * time.Millisecond,
		ReclaimSLA:       10 * time.Second,
		AdmissionTimeout: 200 * time.Millisecond,
		BurstRate:        0,
		BurstCapacity:    0,
		Mode:             ModeOnline,
		Clock:            RealClock{},
		Metrics:          NewMetrics(),
	}
}

func (c *Config) withDefaults() {
	d := DefaultConfig()
	if c.MaxLeases <= 0 {
		c.MaxLeases = d.MaxLeases
	}
	if c.IdleTimeout <= 0 {
		c.IdleTimeout = d.IdleTimeout
	}
	if c.SweepInterval <= 0 {
		c.SweepInterval = d.SweepInterval
	}
	if c.ReclaimSLA <= 0 {
		c.ReclaimSLA = d.ReclaimSLA
	}
	if c.AdmissionTimeout <= 0 {
		c.AdmissionTimeout = d.AdmissionTimeout
	}
	if c.Mode == "" {
		c.Mode = ModeOnline
	}
	if c.Clock == nil {
		c.Clock = d.Clock
	}
	if c.Metrics == nil {
		c.Metrics = d.Metrics
	}
}

// EventType identifies an Event kind.
type EventType string

const (
	EventAcquired  EventType = "acquired"
	EventReclaimed EventType = "reclaimed"
)

// Event is the audit stream entry for a lease lifecycle transition.
type Event struct {
	Type            EventType
	LeaseID         uint64
	ClientID        string
	Fence           uint64
	Reason          Reason
	State           State
	TriggeredAt     time.Time
	CompletedAt     time.Time
	ReclaimLatency  time.Duration
	TransportClosed bool
}
