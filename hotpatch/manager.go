package hotpatch

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

// Manager orchestrates every registered generation. Exactly one generation is
// primary at a time; at most one other runs as shadow. All role changes are
// atomic pointer swaps, so in-flight traffic is never stopped.
type Manager struct {
	mu      sync.RWMutex
	gens    map[string]*genEntry
	primary atomic.Pointer[genEntry]
	shadow  atomic.Pointer[genEntry]

	differ          Differ
	shadowTimeout   time.Duration
	rollbackTimeout time.Duration
	sampleRate      float64
	cpuLimit        float64

	counters   counters
	primaryLat *latencyRing

	mmMu     sync.Mutex
	mismatch []Mismatch
	mmNext   int

	sampler *cpuSampler

	// shadow queue + workers make shadowing bounded: a saturated queue sheds
	// load instead of spawning unbounded goroutines that would eat the CPU
	// budget and steal scheduler time from the primary path.
	shadowTasks      chan shadowTask
	shadowInflight   sync.WaitGroup
	shadowWorkers    int
	shadowQueueDepth int

	// wg tracks detached shadow work so shutdown/drain is deterministic.
	wg sync.WaitGroup

	// switchNs records the nanosecond timestamp of the last role change, used
	// to prove rollback completes inside the SLO window.
	lastSwitchNs atomic.Int64
	sampleState  atomic.Uint64
}

const (
	defaultShadowTimeout   = 2 * time.Second
	defaultRollbackTimeout = 3 * time.Second
	mismatchCapacity       = 256
	latencyCapacity        = 2048
	defaultShadowWorkers   = 4
	defaultShadowQueue     = 1024
)

type shadowTask struct {
	entry   *genEntry
	req     Request
	primary Result
}

// NewManager builds a Manager with production defaults.
func NewManager(opts ...Option) *Manager {
	m := &Manager{
		gens:             make(map[string]*genEntry),
		differ:           DeepEqualDiff{},
		shadowTimeout:    defaultShadowTimeout,
		rollbackTimeout:  defaultRollbackTimeout,
		sampleRate:       1,
		mismatch:         make([]Mismatch, mismatchCapacity),
		primaryLat:       newLatencyRing(latencyCapacity),
		shadowWorkers:    defaultShadowWorkers,
		shadowQueueDepth: defaultShadowQueue,
	}
	for _, o := range opts {
		o(m)
	}
	m.sampler = startCPUSampler(50 * time.Millisecond)
	m.shadowTasks = make(chan shadowTask, m.shadowQueueDepth)
	m.sampleState.Store(uint64(time.Now().UnixNano()) | 1)
	for range m.shadowWorkers {
		m.wg.Add(1)
		go m.shadowWorker()
	}
	return m
}

func (m *Manager) shadowWorker() {
	defer m.wg.Done()
	for task := range m.shadowTasks {
		m.runShadow(task)
		m.shadowInflight.Done()
	}
}

// Register adds a generation in ModeIdle. A health func of nil means always
// healthy.
func (m *Manager) Register(g Generation, health func() bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.gens[g.Name()]; exists {
		return ErrAlreadyActive
	}
	m.gens[g.Name()] = &genEntry{gen: g, mode: ModeIdle, health: health}
	return nil
}

// Promote makes name the primary. The previous primary (if any and still
// healthy) is demoted to shadow so result comparison continues after the
// cutover. The swap is atomic and never blocks in-flight requests.
func (m *Manager) Promote(name string) error {
	m.mu.Lock()
	target, ok := m.gens[name]
	if !ok {
		m.mu.Unlock()
		return ErrUnknownGeneration
	}
	if !target.healthy() {
		m.mu.Unlock()
		return ErrUnhealthyGeneration
	}
	old := m.primary.Load()
	if old != nil && old.gen.Name() == name {
		m.mu.Unlock()
		return nil
	}

	prevShadow := m.shadow.Load()
	target.mode = ModePrimary
	if old != nil {
		old.mode = ModeShadow
		m.shadow.Store(old)
	} else if prevShadow != nil && prevShadow.gen.Name() != name {
		m.shadow.Store(prevShadow)
	}
	if prevShadow != nil && old != nil && prevShadow.gen.Name() != old.gen.Name() {
		prevShadow.mode = ModeIdle
	}
	m.primary.Store(target)
	m.mu.Unlock()

	m.lastSwitchNs.Store(time.Now().UnixNano())
	return nil
}

// SetShadow marks a registered generation as the shadow target. Pass "" to
// disable shadowing without touching the primary.
func (m *Manager) SetShadow(name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if name == "" {
		if s := m.shadow.Load(); s != nil {
			s.mode = ModeIdle
		}
		m.shadow.Store(nil)
		return nil
	}
	target, ok := m.gens[name]
	if !ok {
		return ErrUnknownGeneration
	}
	if cur := m.primary.Load(); cur != nil && cur.gen.Name() == name {
		return ErrAlreadyActive
	}
	if s := m.shadow.Load(); s != nil && s != target {
		s.mode = ModeIdle
	}
	target.mode = ModeShadow
	m.shadow.Store(target)
	return nil
}

// Rollback reverts the primary to name, bounded by rollbackTimeout. It is the
// emergency path used when shadow diffing signals a bad patch: the swap itself
// is a single atomic store, so observed cutover time is microseconds; the
// timeout only guards an optional precondition wait for target health.
func (m *Manager) Rollback(ctx context.Context, name string) (cutover time.Duration, err error) {
	deadline := time.Now().Add(m.rollbackTimeout)
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()

	if err = m.waitHealthy(ctx, name); err != nil {
		return 0, err
	}
	start := time.Now()
	if err = m.Promote(name); err != nil {
		return 0, err
	}
	cutover = time.Since(start)
	return cutover, nil
}

func (m *Manager) waitHealthy(ctx context.Context, name string) error {
	for {
		m.mu.RLock()
		entry, ok := m.gens[name]
		m.mu.RUnlock()
		if !ok {
			return ErrUnknownGeneration
		}
		if entry.healthy() {
			return nil
		}
		select {
		case <-ctx.Done():
			return ErrRollbackTimeout
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// Invoke serves req from the primary and mirrors it to the shadow generation
// without making the caller wait. The primary response is returned; shadow
// divergence is recorded asynchronously.
func (m *Manager) Invoke(ctx context.Context, req Request) (Response, error) {
	primary := m.primary.Load()
	if primary == nil {
		m.counters.bizErrors.Add(1)
		m.counters.total.Add(1)
		return Response{}, ErrNoPrimary
	}

	m.counters.total.Add(1)
	start := time.Now()
	resp, err := primary.gen.Invoke(ctx, req)
	lat := time.Since(start)
	m.primaryLat.record(lat)
	if err != nil {
		m.counters.bizErrors.Add(1)
	}

	primaryResult := Result{OK: err == nil, Body: resp.Body, Err: err, Latency: lat}
	m.dispatchShadow(req, primaryResult)
	return resp, err
}

func (m *Manager) dispatchShadow(req Request, primary Result) {
	shadow := m.shadow.Load()
	if shadow == nil || !shadow.healthy() || !m.admitShadow() {
		if shadow != nil {
			m.counters.shadowDropped.Add(1)
		}
		return
	}
	m.counters.shadowTotal.Add(1)
	task := shadowTask{entry: shadow, req: req, primary: primary}
	m.shadowInflight.Add(1)
	select {
	case m.shadowTasks <- task:
	default:
		// Queue saturated: shed shadow work, never block the primary.
		m.shadowInflight.Done()
		m.counters.shadowDropped.Add(1)
	}
}

func (m *Manager) runShadow(task shadowTask) {
	s := task.entry
	{
		sctx, cancel := context.WithTimeout(context.Background(), m.shadowTimeout)
		defer cancel()
		start := time.Now()
		resp, err := s.gen.Invoke(sctx, task.req)
		shadowLat := time.Since(start)
		m.counters.shadowBusyNs.Add(int64(shadowLat))

		sr := Result{OK: err == nil, Body: resp.Body, Err: err, Latency: shadowLat}
		kind := DiffValue
		if sctx.Err() == context.DeadlineExceeded {
			kind = DiffTimeout
		} else if task.primary.OK != sr.OK || (task.primary.Err == nil) != (sr.Err == nil) {
			kind = DiffError
		}
		equal, detail := m.differ.Compare(task.primary, sr)
		if equal {
			m.counters.match.Add(1)
			return
		}
		m.counters.mismatch.Add(1)
		m.recordMismatch(Mismatch{
			At:         time.Now(),
			RequestID:  task.req.ID,
			Primary:    m.primaryName(),
			Shadow:     s.gen.Name(),
			Kind:       kind,
			PrimaryLat: task.primary.Latency,
			ShadowLat:  shadowLat,
			Detail:     detail,
		})
	}
}

// admitShadow applies sampling and the CPU admission guard.
func (m *Manager) admitShadow() bool {
	if m.sampleRate <= 0 {
		return false
	}
	if m.sampleRate < 1 {
		// Lock-free xorshift keeps the admission check off the primary
		// critical section; fairness is irrelevant for traffic sampling.
		x := m.sampleState.Load()
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		m.sampleState.Store(x)
		if float64(x>>11)/float64(1<<53) >= m.sampleRate {
			return false
		}
	}
	if m.cpuLimit > 0 && m.sampler.utilisation() >= m.cpuLimit {
		return false
	}
	return true
}

func (m *Manager) recordMismatch(mm Mismatch) {
	m.mmMu.Lock()
	m.mismatch[m.mmNext] = mm
	m.mmNext = (m.mmNext + 1) % len(m.mismatch)
	m.mmMu.Unlock()
}

func (m *Manager) primaryName() string {
	if p := m.primary.Load(); p != nil {
		return p.gen.Name()
	}
	return ""
}

// WaitDrained blocks until all detached shadow invocations finish.
func (m *Manager) WaitDrained() { m.shadowInflight.Wait() }

// Close drains shadow work and releases every generation and the CPU sampler.
func (m *Manager) Close(ctx context.Context) error {
	close(m.shadowTasks)
	m.wg.Wait()
	m.sampler.close()
	var firstErr error
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, e := range m.gens {
		if err := e.gen.Close(ctx); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
