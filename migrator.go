package volreplace

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

type Migrator struct {
	source Volume
	target Volume
	cfg    Config

	blockSize   int64
	blockLocks  []sync.RWMutex
	copied      []bool
	totalBytes  int64
	totalBlocks int64

	copiedBlocks atomic.Int64
	copiedBytes  atomic.Int64
	tempBytes    atomic.Int64
	tempLimit    int64
	limiter      *bandwidthLimiter

	readCount      atomic.Int64
	writeCount     atomic.Int64
	dualWriteCount atomic.Int64
	copyBytes      atomic.Int64

	state atomic.Int32

	gate     sync.RWMutex
	startMu  sync.Mutex
	started  bool
	copyCtx  context.Context
	copyStop context.CancelFunc
	copyWG   sync.WaitGroup
	done     chan struct{}
	doneOnce sync.Once

	mu              sync.Mutex
	lastErr         error
	startedAt       time.Time
	switchedAt      time.Time
	retainedUntil   time.Time
	cutoverDuration time.Duration
	sourceClosed    bool
	cleanupTimer    *time.Timer
}

func NewMigrator(source, target Volume, cfg Config) (*Migrator, error) {
	if source == nil || target == nil {
		return nil, fmt.Errorf("%w: source and target are required", ErrInvalidConfig)
	}
	cfg = cfg.normalized()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if source.Size() > target.Size() {
		return nil, fmt.Errorf("%w: source=%d target=%d", ErrTargetTooSmall, source.Size(), target.Size())
	}
	total := source.Size()
	blocks := (total + cfg.BlockSize - 1) / cfg.BlockSize
	m := &Migrator{
		source:      source,
		target:      target,
		cfg:         cfg,
		blockSize:   cfg.BlockSize,
		blockLocks:  make([]sync.RWMutex, blocks),
		copied:      make([]bool, blocks),
		totalBytes:  total,
		totalBlocks: blocks,
		done:        make(chan struct{}),
		limiter:     &bandwidthLimiter{rate: cfg.effectiveCopyRate()},
	}
	used := target.UsedBytes()
	m.tempLimit = int64(float64(used) * MaxTempRatio)
	return m, nil
}

func (m *Migrator) Source() Volume { return m.source }
func (m *Migrator) Target() Volume { return m.target }

func (m *Migrator) Start(ctx context.Context) error {
	m.startMu.Lock()
	defer m.startMu.Unlock()
	if m.started {
		return ErrAlreadyStarted
	}
	switch m.loadState() {
	case StateIdle:
	case StateClosed:
		return ErrClosed
	default:
		return ErrAlreadyStarted
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	m.started = true
	m.copyCtx, m.copyStop = context.WithCancel(context.Background())
	m.gate.Lock()
	m.storeState(StateMigrating)
	m.mu.Lock()
	m.startedAt = time.Now()
	m.mu.Unlock()
	m.gate.Unlock()

	if m.totalBlocks == 0 {
		m.finishCopy(nil)
		return nil
	}
	m.copyWG.Add(1)
	go m.copyLoop(m.copyCtx)
	return nil
}

func (m *Migrator) Wait(ctx context.Context) error {
	if !m.IsStarted() {
		return ErrNotStarted
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-m.done:
		if err := m.Error(); err != nil {
			return fmt.Errorf("%w: %v", ErrMigrationFailed, err)
		}
		return nil
	}
}

func (m *Migrator) IsStarted() bool {
	m.startMu.Lock()
	defer m.startMu.Unlock()
	return m.started
}

func (m *Migrator) Finish() <-chan struct{} { return m.done }

func (m *Migrator) State() State { return State(m.state.Load()) }

func (m *Migrator) loadState() State { return State(m.state.Load()) }

func (m *Migrator) storeState(s State) { m.state.Store(int32(s)) }

func (m *Migrator) Error() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.lastErr
}

func (m *Migrator) fail(err error) {
	if err == nil {
		return
	}
	m.mu.Lock()
	if m.lastErr == nil {
		m.lastErr = err
	}
	m.mu.Unlock()
	for {
		s := m.loadState()
		if s != StateMigrating {
			break
		}
		if m.state.CompareAndSwap(int32(StateMigrating), int32(StateFailed)) {
			break
		}
	}
	m.doneOnce.Do(func() { close(m.done) })
}

func (m *Migrator) finishCopy(err error) {
	if err != nil {
		m.fail(err)
		return
	}
	m.doneOnce.Do(func() { close(m.done) })
}

func (m *Migrator) snapshot() Snapshot {
	s := Snapshot{
		State:              m.State(),
		Mode:               m.cfg.Mode,
		BlocksTotal:        m.totalBlocks,
		BlocksCopied:       m.copiedBlocks.Load(),
		BytesTotal:         m.totalBytes,
		BytesCopied:        m.copiedBytes.Load(),
		ReadCount:          m.readCount.Load(),
		WriteCount:         m.writeCount.Load(),
		CopyBytes:          m.copyBytes.Load(),
		TempBytes:          m.tempBytes.Load(),
		TempLimit:          m.tempLimit,
		CopyBytesPerSecond: m.cfg.effectiveCopyRate(),
	}
	m.mu.Lock()
	s.StartedAt = m.startedAt
	s.SwitchedAt = m.switchedAt
	s.RetainedUntil = m.retainedUntil
	s.CutoverDuration = m.cutoverDuration
	if m.lastErr != nil {
		s.LastError = m.lastErr.Error()
	}
	m.mu.Unlock()
	return s
}

func (m *Migrator) Snapshot() Snapshot { return m.snapshot() }

func (m *Migrator) blockRange(off int64, length int) (int64, int64, error) {
	if err := checkRange(off, length, m.totalBytes); err != nil {
		return 0, 0, err
	}
	if length == 0 {
		return 0, 0, nil
	}
	first := off / m.blockSize
	last := (off + int64(length) - 1) / m.blockSize
	return first, last, nil
}

func (m *Migrator) lockBlocks(first, last int64, exclusive bool) func() {
	for i := first; i <= last; i++ {
		if exclusive {
			m.blockLocks[i].Lock()
		} else {
			m.blockLocks[i].RLock()
		}
	}
	return func() {
		for i := last; i >= first; i-- {
			if exclusive {
				m.blockLocks[i].Unlock()
			} else {
				m.blockLocks[i].RUnlock()
			}
		}
	}
}
