// Package engine implements a bounded execution engine with explicit
// ownership lineage and owner-scoped retirement of execution units.
package engine

import (
	"context"
	"errors"
	"sync"
	"time"
)

// State of an execution unit.
type State uint8

const (
	StatePending State = iota
	StateRunning
	StateOrphan // owner retired while the unit was still alive
	StateDone
)

func (s State) String() string {
	switch s {
	case StatePending:
		return "pending"
	case StateRunning:
		return "running"
	case StateOrphan:
		return "orphan"
	default:
		return "done"
	}
}

// UnitKind separates short request units from long-lived resident units so
// latency SLOs are measured only against request traffic.
type UnitKind uint8

const (
	UnitKindRequest UnitKind = iota
	UnitKindResident
)

// ErrRejected is returned when the work queue is saturated and non-blocking
// submission is requested.
var ErrRejected = errors.New("engine: work queue saturated, submission rejected")

var (
	errEngineClosed   = errors.New("engine: closed")
	errOwnerExists    = errors.New("engine: owner already registered")
	errOwnerUnknown   = errors.New("engine: unknown owner")
	errOwnerRetired   = errors.New("engine: owner retired")
	errParentUnknown  = errors.New("engine: parent unit unknown")
	errParentFinished = errors.New("engine: parent unit already finished")
)

// Config controls engine sizing and reclamation behavior.
type Config struct {
	Workers          int           // bounded worker pool size
	QueueDepth       int           // bounded pending-work queue
	ReapInterval     time.Duration // how often the reaper scans orphans
	ReapGrace        time.Duration // delay before an orphan is force-reclaimed
	InlineOnSaturate bool          // run rejected work inline instead of erroring
}

// Validate enforces the bounded-reclamation contract: orphan retirement may
// be deferred, but never more than 30 seconds.
func (c Config) Validate() error {
	if c.Workers <= 0 {
		return errors.New("engine: Workers must be positive")
	}
	if c.QueueDepth < 0 {
		return errors.New("engine: QueueDepth must be non-negative")
	}
	if c.ReapInterval <= 0 {
		return errors.New("engine: ReapInterval must be positive")
	}
	if c.ReapGrace < 0 || c.ReapGrace > 30*time.Second {
		return errors.New("engine: ReapGrace must be within [0, 30s]")
	}
	return nil
}

// Unit is one tracked execution unit (a goroutine running in the pool).
type Unit struct {
	ID        uint64
	OwnerID   string
	ParentID  uint64 // 0 means a top-level unit
	Name      string
	Submitted time.Time
	Started   time.Time
	Finished  time.Time
	State     State
	OrphanAt  time.Time
	Err       error

	ctx    context.Context
	cancel context.CancelFunc
	work   func(context.Context) error
	kind   UnitKind
}

// Context returns the unit's cancellation context. Work functions should
// respect it so owner retirement interrupts in-flight work.
func (u *Unit) Context() context.Context { return u.ctx }

type owner struct {
	id        string
	ctx       context.Context
	cancel    context.CancelFunc
	retired   bool
	units     map[uint64]struct{}
	retiredAt time.Time
}

// Engine owns the worker pool, lineage registry and reaper.
type Engine struct {
	cfg Config

	mu     sync.RWMutex
	units  map[uint64]*Unit
	owners map[string]*owner
	nextID uint64
	closed bool

	work       chan *Unit
	wg         sync.WaitGroup
	rootCtx    context.Context
	rootCancel context.CancelFunc

	metrics     *metrics
	hist        *latencyHistogram
	waitHist    *latencyHistogram
	execHist    *latencyHistogram
	reclaimHist *latencyHistogram
	reap        *reaper
}

// New constructs an engine and starts its bounded worker pool plus reaper.
func New(cfg Config) (*Engine, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	rootCtx, rootCancel := context.WithCancel(context.Background())
	e := &Engine{
		cfg:         cfg,
		units:       make(map[uint64]*Unit),
		owners:      make(map[string]*owner),
		work:        make(chan *Unit, cfg.QueueDepth),
		rootCtx:     rootCtx,
		rootCancel:  rootCancel,
		metrics:     newMetrics(),
		hist:        newLatencyHistogram(),
		waitHist:    newLatencyHistogram(),
		execHist:    newLatencyHistogram(),
		reclaimHist: newLatencyHistogram(),
	}
	e.reap = newReaper(e, cfg.ReapInterval, cfg.ReapGrace)
	for i := 0; i < cfg.Workers; i++ {
		e.wg.Add(1)
		go e.worker(i)
	}
	go e.reap.run(rootCtx)
	return e, nil
}
