package logiso

import (
	"sync"
	"sync/atomic"
)

const (
	// DefaultTotalMemoryBytes is the hard, process-wide cap for all buffered
	// log data: 256 MiB.
	DefaultTotalMemoryBytes = 256 << 20
	// DefaultAuditMemoryBytes reserves the durable lane share of the cap.
	DefaultAuditMemoryBytes = 64 << 20
)

// memGate is a counting semaphore that bounds buffered bytes and tracks the
// high-water mark. Each reservation equals the encoded size of one entry, so
// admitted in-flight bytes can never exceed the configured capacity.
type memGate struct {
	capacity int64
	tokens   atomic.Int64
	peak     atomic.Int64
	// cond serializes blocking waiters with releases so a wakeup can never be
	// lost: the condition is always re-checked while holding cond.L.
	mu   sync.Mutex
	cond *sync.Cond
}

func newMemGate(capacity int64) *memGate {
	if capacity < 1 {
		panic("logiso: gate capacity must be positive")
	}
	g := &memGate{capacity: capacity}
	g.cond = sync.NewCond(&g.mu)
	return g
}

// tryAcquire reserves n bytes without blocking. It reports whether the
// reservation succeeded.
func (g *memGate) tryAcquire(n int64) bool {
	for {
		cur := g.tokens.Load()
		if cur+n > g.capacity {
			return false
		}
		if g.tokens.CompareAndSwap(cur, cur+n) {
			g.recordPeak(cur + n)
			return true
		}
	}
}

// acquire reserves n bytes, blocking until enough capacity is available. It is
// only used by the durable lane, where dropping is never permitted.
func (g *memGate) acquire(n int64) {
	if !g.tryAcquire(n) {
		g.waitAcquire(n)
	}
}

func (g *memGate) waitAcquire(n int64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for {
		if g.tryAcquire(n) {
			return
		}
		// Wait atomically releases the lock and parks; Signal from release is
		// therefore never missed. The loop re-checks capacity on wakeup.
		g.cond.Wait()
	}
}

// release returns n bytes and wakes one blocked acquirer if any.
func (g *memGate) release(n int64) {
	newVal := g.tokens.Add(-n)
	if newVal < 0 {
		panic("logiso: gate released more bytes than acquired")
	}
	g.cond.Signal()
}

// rollback undoes a reservation; it is the non-panicking counterpart of
// release used on an acquire path that fails a later, separate gate.
func (g *memGate) rollback(n int64) {
	newVal := g.tokens.Add(-n)
	if newVal < 0 {
		g.tokens.Add(n)
		return
	}
	g.cond.Signal()
}

func (g *memGate) recordPeak(v int64) {
	for {
		peak := g.peak.Load()
		if v <= peak || g.peak.CompareAndSwap(peak, v) {
			return
		}
	}
}

func (g *memGate) used() int64 { return g.tokens.Load() }

func (g *memGate) peakUsed() int64 { return g.peak.Load() }
