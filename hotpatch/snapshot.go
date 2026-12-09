package hotpatch

import (
	"time"
)

// Metrics is a point-in-time, lock-free/consistent-enough view used for SLO
// evaluation and dashboards.
type Metrics struct {
	Primary          string
	Shadow           string
	TotalRequests    uint64
	BusinessErrors   uint64
	BusinessErrRate  float64
	PrimaryP99       time.Duration
	ShadowRequests   uint64
	ShadowDropped    uint64
	ShadowMatches    uint64
	ShadowMismatches uint64
	ShadowBusyTime   time.Duration
	CPUUtilisation   float64
	LastRoleChange   time.Time
}

// Snapshot collects the current metrics.
func (m *Manager) Snapshot() Metrics {
	total := m.counters.total.Load()
	errs := m.counters.bizErrors.Load()
	var rate float64
	if total > 0 {
		rate = float64(errs) / float64(total)
	}
	var last time.Time
	if ns := m.lastSwitchNs.Load(); ns > 0 {
		last = time.Unix(0, ns)
	}
	shadowName := ""
	if s := m.shadow.Load(); s != nil {
		shadowName = s.gen.Name()
	}
	return Metrics{
		Primary:          m.primaryName(),
		Shadow:           shadowName,
		TotalRequests:    total,
		BusinessErrors:   errs,
		BusinessErrRate:  rate,
		PrimaryP99:       m.primaryLat.quantile(0.99),
		ShadowRequests:   m.counters.shadowTotal.Load(),
		ShadowDropped:    m.counters.shadowDropped.Load(),
		ShadowMatches:    m.counters.match.Load(),
		ShadowMismatches: m.counters.mismatch.Load(),
		ShadowBusyTime:   time.Duration(m.counters.shadowBusyNs.Load()),
		CPUUtilisation:   m.sampler.utilisation(),
		LastRoleChange:   last,
	}
}

// Mismatches returns a copy of retained mismatch records, newest first.
func (m *Manager) Mismatches() []Mismatch {
	m.mmMu.Lock()
	defer m.mmMu.Unlock()
	out := make([]Mismatch, 0, len(m.mismatch))
	for i := len(m.mismatch) - 1; i >= 0; i-- {
		idx := (m.mmNext + i) % len(m.mismatch)
		mm := m.mismatch[idx]
		if mm.RequestID == "" {
			continue
		}
		out = append(out, mm)
	}
	return out
}

// SetHealth replaces the health probe for a registered generation.
func (m *Manager) SetHealth(name string, health func() bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	entry, ok := m.gens[name]
	if !ok {
		return ErrUnknownGeneration
	}
	entry.health = health
	return nil
}

// Mode reports the current role of a generation.
func (m *Manager) Mode(name string) (Mode, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	entry, ok := m.gens[name]
	if !ok {
		return ModeIdle, ErrUnknownGeneration
	}
	return entry.mode, nil
}
