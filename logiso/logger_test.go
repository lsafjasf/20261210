package logiso

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type recordingSink struct {
	mu      sync.Mutex
	entries []Entry
	stall   chan struct{}
	delay   time.Duration
}

func newRecordingSink() *recordingSink {
	return &recordingSink{stall: make(chan struct{})}
}

func (r *recordingSink) Write(e Entry) error {
	if r.delay > 0 {
		time.Sleep(r.delay)
	}
	if r.stall != nil {
		<-r.stall
	}
	r.mu.Lock()
	r.entries = append(r.entries, e)
	r.mu.Unlock()
	return nil
}

func (r *recordingSink) Close() error { return nil }

func (r *recordingSink) snapshot() []Entry {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]Entry, len(r.entries))
	copy(out, r.entries)
	return out
}

func (r *recordingSink) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.entries)
}

func (r *recordingSink) auditCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, e := range r.entries {
		if e.Level == LevelAudit {
			n++
		}
	}
	return n
}

func testConfig() Config {
	return Config{
		DurableQueue:     256,
		DroppableQueue:   256,
		TotalMemoryBytes: 1 << 20,
		AuditMemoryBytes: 256 << 10,
		WriteRetry:       time.Millisecond,
	}
}

func TestDroppableEntriesAreDroppedUnderPressure(t *testing.T) {
	sink := newRecordingSink()
	close(sink.stall)
	sink.delay = 2 * time.Millisecond
	l := New(sink, testConfig())
	defer l.Close()

	var accepted, dropped int
	for i := 0; i < 20000; i++ {
		if l.Debug("low-level payload", map[string]any{"i": i}) {
			accepted++
		} else {
			dropped++
		}
	}
	if dropped == 0 {
		t.Fatalf("expected low-level drops under a slow sink, got accepted=%d dropped=%d", accepted, dropped)
	}
	s := l.Stats()
	if s.DroppableDropped == 0 {
		t.Fatalf("stats report no drops: %+v", s)
	}
}

func TestAuditEntriesAreNeverDropped(t *testing.T) {
	sink := newRecordingSink() // never unblocks during the test
	l := New(sink, testConfig())

	const n = 500
	done := make(chan struct{})
	go func() {
		for i := 0; i < n; i++ {
			if !l.Audit("durable event", map[string]any{"i": i}) {
				t.Errorf("audit entry %d rejected", i)
			}
		}
		close(done)
	}()

	// With a fully stalled destination the durable lane is permitted to
	// apply backpressure; once the destination recovers every entry must
	// still be delivered exactly once.
	time.Sleep(50 * time.Millisecond)
	close(sink.stall)
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("audit producers did not finish after sink recovery")
	}
	if err := l.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if got := sink.count(); got != n {
		t.Fatalf("audit completeness violated: want %d delivered, got %d", n, got)
	}
}

func TestMemoryNeverExceedsCap(t *testing.T) {
	sink := newRecordingSink() // stalled: entries stay buffered
	cfg := testConfig()
	l := New(sink, cfg)

	stop := make(chan struct{})
	for w := 0; w < 8; w++ {
		go func() {
			i := 0
			for {
				select {
				case <-stop:
					return
				default:
				}
				l.Audit("buffered", map[string]any{"i": i})
				i++
			}
		}()
	}

	time.Sleep(150 * time.Millisecond)
	s := l.Stats()
	total := s.DurableMemoryUsed + s.DroppableMemory
	if total > cfg.TotalMemoryBytes {
		t.Fatalf("memory cap exceeded: %d > %d (stats %+v)", total, cfg.TotalMemoryBytes, s)
	}
	close(stop)
	close(sink.stall)
	_ = l.Close()
}

func TestSwitchSinkKeepsAuditTrailComplete(t *testing.T) {
	first := newRecordingSink()
	close(first.stall)
	second := newRecordingSink()
	close(second.stall)
	l := New(first, testConfig())

	const before = 1000
	for i := 0; i < before; i++ {
		l.Audit("before-switch", map[string]any{"i": i})
	}
	if err := l.SwitchSink(second); err != nil {
		t.Fatal(err)
	}
	const after = 1000
	for i := 0; i < after; i++ {
		l.Audit("after-switch", map[string]any{"i": i})
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	if got := first.count(); got != before {
		t.Fatalf("old sink: want %d entries, got %d", before, got)
	}
	if got := second.count(); got != after {
		t.Fatalf("new sink: want %d entries, got %d", after, got)
	}
	for _, e := range second.snapshot() {
		if e.Message != "after-switch" {
			t.Fatalf("entry leaked into wrong sink: %q", e.Message)
		}
	}
	if l.Stats().Switches != 1 {
		t.Fatalf("switch count = %d, want 1", l.Stats().Switches)
	}
}

func TestSlowDroppableDestinationDoesNotBlockDurableLane(t *testing.T) {
	slow := newRecordingSink() // stalls permanently
	l := New(slow, testConfig())

	// Flood the droppable lane so its buffers and memory fill up.
	stop := make(chan struct{})
	for w := 0; w < 4; w++ {
		go func() {
			for {
				select {
				case <-stop:
					return
				default:
					l.Debug("noise", nil)
				}
			}
		}()
	}
	time.Sleep(50 * time.Millisecond)

	start := time.Now()
	for i := 0; i < 100; i++ {
		if !l.Audit("must go through", map[string]any{"i": i}) {
			t.Fatal("audit entry rejected while droppable lane was stalled")
		}
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("durable lane contaminated by slow sink: %v", elapsed)
	}

	close(stop)
	close(slow.stall)
	_ = l.Close()
	if got := l.Stats().DurableEnqueued; got != 100 {
		t.Fatalf("durable enqueued = %d, want 100", got)
	}
}

type flakySink struct {
	failures atomic.Int32
	got      chan Entry
}

func (f *flakySink) Write(e Entry) error {
	if f.failures.Add(1) <= 3 {
		return errFlaky
	}
	f.got <- e
	return nil
}

func (f *flakySink) Close() error { return nil }

var errFlaky = &flakyError{}

type flakyError struct{}

func (e *flakyError) Error() string { return "flaky sink" }

func TestDurableWriteRetriesUntilDelivered(t *testing.T) {
	sink := &flakySink{got: make(chan Entry, 1)}
	l := New(sink, testConfig())
	l.Audit("retry me", nil)
	select {
	case e := <-sink.got:
		if e.Message != "retry me" {
			t.Fatalf("unexpected entry %q", e.Message)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("audit entry never delivered after retries")
	}
	_ = l.Close()
	if l.Stats().SinkWriteErrors < 3 {
		t.Fatalf("expected retried errors, stats=%+v", l.Stats())
	}
}
