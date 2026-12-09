// Package hotpatch provides zero-downtime online patching with dual
// generations running in parallel, shadow-traffic result diffing, atomic
// primary switching and bounded rollback.
package hotpatch

import (
	"context"
	"errors"
	"time"
)

// Mode controls how a generation participates in traffic.
type Mode uint8

const (
	// ModeIdle: registered but receives no traffic.
	ModeIdle Mode = iota
	// ModePrimary: serves the response back to the caller.
	ModePrimary
	// ModeShadow: receives mirrored traffic, response is only compared.
	ModeShadow
)

func (m Mode) String() string {
	switch m {
	case ModePrimary:
		return "primary"
	case ModeShadow:
		return "shadow"
	default:
		return "idle"
	}
}

var (
	// ErrNoPrimary is returned when no generation can serve the request.
	ErrNoPrimary = errors.New("hotpatch: no primary generation available")
	// ErrUnknownGeneration is returned for operations on a missing generation.
	ErrUnknownGeneration = errors.New("hotpatch: unknown generation")
	// ErrAlreadyActive is returned when the target generation already owns the
	// requested role.
	ErrAlreadyActive = errors.New("hotpatch: generation already in that mode")
)

// Request is the unit of work handed to every generation.
type Request struct {
	ID      string
	Payload any
}

// Response is what a generation returns. Body is compared by the differ.
type Response struct {
	Body any
}

// Generation is one implementation of the business logic, e.g. the old code
// ("gen-a") and the patched new code ("gen-b").
//
// Implementations must be safe for concurrent invocation.
type Generation interface {
	// Name is the unique, stable identifier of the generation.
	Name() string
	// Invoke executes the request. The provided context is cancelled as soon
	// as the caller no longer needs the result (shadow work is detached).
	Invoke(ctx context.Context, req Request) (Response, error)
	// Close releases resources held by the generation. It must not block on
	// in-flight requests beyond ctx.
	Close(ctx context.Context) error
}

// genEntry bundles a generation with bookkeeping state.
type genEntry struct {
	gen    Generation
	mode   Mode
	health func() bool
}

func (e *genEntry) healthy() bool {
	if e.health == nil {
		return true
	}
	return e.health()
}

// Option configures a Manager at construction.
type Option func(*Manager)

// WithShadowTimeout bounds how long a shadow invocation may run before it is
// abandoned. Default 2s.
func WithShadowTimeout(d time.Duration) Option {
	return func(m *Manager) { m.shadowTimeout = d }
}

// WithShadowSampleRate only mirrors a fraction of traffic to the shadow
// generation. 1.0 (default) mirrors everything; 0 disables shadowing.
func WithShadowSampleRate(r float64) Option {
	return func(m *Manager) { m.sampleRate = r }
}

// WithShadowWorkers runs mirrored requests on a bounded, reusable worker
// pool instead of spawning a goroutine per request. A full queue sheds
// shadow load, which is the primary mechanism keeping the shadow CPU
// surcharge inside its budget. Default 4 workers, queue 1024.
func WithShadowWorkers(workers, queueDepth int) Option {
	return func(m *Manager) {
		m.shadowWorkers = workers
		m.shadowQueueDepth = queueDepth
	}
}

// WithCPUAdmission rejects extra shadow work while process CPU is above the
// given ratio (0..1), protecting the primary p99 budget.
func WithCPUAdmission(limit float64) Option {
	return func(m *Manager) { m.cpuLimit = limit }
}

// WithRollbackTimeout bounds the rollback path. Default 3s per SLO.
func WithRollbackTimeout(d time.Duration) Option {
	return func(m *Manager) { m.rollbackTimeout = d }
}

// WithDiff registers the result comparator. Defaults to DeepEqualDiff.
func WithDiff(d Differ) Option {
	return func(m *Manager) { m.differ = d }
}
