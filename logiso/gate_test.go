package logiso

import (
	"sync"
	"testing"
	"time"
)

// TestGateWakeupUnderChurn fills a small gate and parks many blocking
// acquirers, then releases one token at a time. Every worker must block in
// cond.Wait before being woken, so a lost wakeup deadlocks the test rather
// than passing silently.
func TestGateWakeupUnderChurn(t *testing.T) {
	const (
		capacity = 4096
		step     = 64
		workers  = 16
	)
	if capacity%step != 0 {
		t.Fatal("capacity must be a multiple of step")
	}
	tokens := capacity / step
	g := newMemGate(capacity)
	if !g.tryAcquire(capacity) {
		t.Fatal("failed to fill gate")
	}

	var wg sync.WaitGroup
	got := make(chan struct{}, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			g.acquire(step)
			got <- struct{}{}
		}()
	}

	// Give workers time to park, then wake exactly one per cycle.
	time.Sleep(50 * time.Millisecond)
	for cycle := 0; cycle < workers; cycle++ {
		g.release(step)
		select {
		case <-got:
		case <-time.After(5 * time.Second):
			t.Fatalf("cycle %d: worker not woken (lost wakeup)", cycle)
		}
		// The worker's acquisition returns the gate to full, so the next
		// release again wakes a genuinely parked worker.
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("workers did not finish")
	}

	// The workers' reservations are drawn from the original fill, so
	// releasing the fill's token count returns the gate to zero.
	for i := 0; i < tokens; i++ {
		g.release(step)
	}
	if used := g.used(); used != 0 {
		t.Fatalf("gate leaked tokens: used=%d", used)
	}
}

func TestLogAfterCloseRejects(t *testing.T) {
	sink := newRecordingSink()
	close(sink.stall)
	l := New(sink, testConfig())
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if l.Audit("late", nil) {
		t.Fatal("Audit after Close must be rejected")
	}
	if l.Debug("late", nil) {
		t.Fatal("Debug after Close must be rejected")
	}
	if err := l.SwitchSink(sink); err != ErrClosed {
		t.Fatalf("SwitchSink after Close: got %v want ErrClosed", err)
	}
}
