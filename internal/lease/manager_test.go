package lease

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type testTransport struct {
	closes atomic.Int32
}

func (t *testTransport) Close() error {
	t.closes.Add(1)
	return nil
}

func newTestManager(t *testing.T, cfg Config) *Manager {
	t.Helper()
	m := NewManager(cfg)
	t.Cleanup(func() { _ = m.Close(context.Background()) })
	return m
}

func TestAcquireAssignsGenerationAndIndex(t *testing.T) {
	m := newTestManager(t, Config{MaxLeases: 10})
	tr := &testTransport{}
	l, err := m.Acquire(context.Background(), "client-1", tr)
	if err != nil {
		t.Fatal(err)
	}
	if l.ID() == 0 || l.Fence() != 1 || l.State() != StateActive {
		t.Fatalf("unexpected lease: %+v", l)
	}
	if got, ok := m.LeaseByClient("client-1"); !ok || got != l {
		t.Fatal("client index mismatch")
	}
	if m.LeaseCount() != 1 || m.ClientCount() != 1 || m.SlotUsage() != 1 {
		t.Fatalf("counts wrong: leases=%d clients=%d slots=%d", m.LeaseCount(), m.ClientCount(), m.SlotUsage())
	}
}

func TestConcurrentReclaimIsExactlyOnce(t *testing.T) {
	m := newTestManager(t, Config{MaxLeases: 10})
	tr := &testTransport{}
	l, err := m.Acquire(context.Background(), "hot", tr)
	if err != nil {
		t.Fatal(err)
	}

	const n = 64
	var wg sync.WaitGroup
	var winners atomic.Int32
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := m.Reclaim(l.ID(), l.Fence(), ReasonClosed)
			if err == nil {
				winners.Add(1)
			}
		}()
	}
	wg.Wait()

	if winners.Load() != 1 {
		t.Fatalf("expected exactly one CAS winner, got %d", winners.Load())
	}
	if tr.closes.Load() != 1 {
		t.Fatalf("transport closed %d times, want 1", tr.closes.Load())
	}
	if m.Metrics().ReclaimTotal.Load() != 1 {
		t.Fatalf("reclaim total=%d want 1", m.Metrics().ReclaimTotal.Load())
	}
	if l.State() != StateReclaimed {
		t.Fatalf("lease state=%s want reclaimed", l.State())
	}
	if err := m.VerifyQuiescent(); err != nil {
		t.Fatalf("quiescent verify: %v", err)
	}
}

func TestFenceRejectsStaleGeneration(t *testing.T) {
	m := newTestManager(t, Config{MaxLeases: 10})
	oldTr := &testTransport{}
	old, err := m.Acquire(context.Background(), "dup", oldTr)
	if err != nil {
		t.Fatal(err)
	}
	newTr := &testTransport{}
	fresh, err := m.Acquire(context.Background(), "dup", newTr)
	if err != nil {
		t.Fatal(err)
	}
	if fresh.Fence() != old.Fence()+1 {
		t.Fatalf("fence not incremented: old=%d new=%d", old.Fence(), fresh.Fence())
	}
	if oldTr.closes.Load() != 1 {
		t.Fatalf("old transport closes=%d want 1", oldTr.closes.Load())
	}
	if newTr.closes.Load() != 0 {
		t.Fatalf("new transport closed unexpectedly %d", newTr.closes.Load())
	}

	err = m.ReclaimClient("dup", old.Fence(), ReasonClosed)
	if !errors.Is(err, ErrStaleFence) {
		t.Fatalf("expected ErrStaleFence, got %v", err)
	}
	if m.Metrics().FenceRejected.Load() != 1 {
		t.Fatalf("fence rejected metric=%d want 1", m.Metrics().FenceRejected.Load())
	}
	if fresh.State() != StateActive || newTr.closes.Load() != 0 {
		t.Fatal("healthy replacement was affected by stale callback")
	}
	if _, ok := m.Lease(old.ID()); ok {
		t.Fatal("old lease id should be removed from index")
	}
	if err := m.Reclaim(old.ID(), old.Fence(), ReasonClosed); !errors.Is(err, ErrLeaseNotFound) {
		t.Fatalf("expected ErrLeaseNotFound for old id, got %v", err)
	}
}

func TestCapacityAdmissionTimeoutAndReuse(t *testing.T) {
	m := newTestManager(t, Config{MaxLeases: 2, AdmissionTimeout: 150 * time.Millisecond})
	t1 := &testTransport{}
	t2 := &testTransport{}
	l1, err := m.Acquire(context.Background(), "a", t1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Acquire(context.Background(), "b", t2); err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	_, err = m.Acquire(context.Background(), "c", &testTransport{})
	if !errors.Is(err, ErrCapacityFull) {
		t.Fatalf("expected ErrCapacityFull, got %v", err)
	}
	if d := time.Since(start); d < 120*time.Millisecond {
		t.Fatalf("admission returned too early: %s", d)
	}
	if m.Metrics().AdmissionTimeout.Load() != 1 {
		t.Fatalf("admission timeout metric=%d", m.Metrics().AdmissionTimeout.Load())
	}

	if err := m.Reclaim(l1.ID(), l1.Fence(), ReasonHalfClose); err != nil {
		t.Fatal(err)
	}
	l3, err := m.Acquire(context.Background(), "c", &testTransport{})
	if err != nil {
		t.Fatalf("reuse after reclaim failed: %v", err)
	}
	if m.SlotUsage() != 2 || m.ClientCount() != 2 {
		t.Fatalf("capacity accounting wrong: slots=%d clients=%d", m.SlotUsage(), m.ClientCount())
	}
	_ = l3
}

func TestSweepIdleWithFakeClock(t *testing.T) {
	clk := NewFakeClock(time.Unix(1_700_000_000, 0))
	m := newTestManager(t, Config{
		MaxLeases:   10,
		IdleTimeout: 100 * time.Millisecond,
		Clock:       clk,
		Mode:        ModeOnline,
	})
	l1, err := m.Acquire(context.Background(), "fresh", &testTransport{})
	if err != nil {
		t.Fatal(err)
	}
	l2, err := m.Acquire(context.Background(), "silent", &testTransport{})
	if err != nil {
		t.Fatal(err)
	}

	clk.Advance(50 * time.Millisecond)
	if n := m.Sweep(clk.Now()); n != 0 {
		t.Fatalf("sweep reclaimed %d leases before timeout", n)
	}
	l1.Touch(clk.Now())

	clk.Advance(60 * time.Millisecond)
	if n := m.Sweep(clk.Now()); n != 1 {
		t.Fatalf("sweep reclaimed %d leases, want 1", n)
	}
	if l2.State() != StateReclaimed {
		t.Fatalf("silent lease state=%s want reclaimed", l2.State())
	}
	if l1.State() != StateActive {
		t.Fatalf("touched lease state=%s want active", l1.State())
	}
	if m.Metrics().ReclaimCountFor(ReasonIdle) != 1 {
		t.Fatalf("idle counter=%d want 1", m.Metrics().ReclaimCountFor(ReasonIdle))
	}
}

func TestCloseDrainsAllLeases(t *testing.T) {
	m := NewManager(Config{MaxLeases: 100})
	trs := make([]*testTransport, 50)
	for i := range trs {
		trs[i] = &testTransport{}
		if _, err := m.Acquire(context.Background(), fmt.Sprintf("c-%d", i), trs[i]); err != nil {
			t.Fatal(err)
		}
	}
	if err := m.Close(context.Background()); err != nil {
		t.Fatalf("close: %v", err)
	}
	for i, tr := range trs {
		if tr.closes.Load() != 1 {
			t.Fatalf("transport %d closes=%d want 1", i, tr.closes.Load())
		}
	}
	if m.Metrics().ReclaimCountFor(ReasonShutdown) != 50 {
		t.Fatalf("shutdown reclaims=%d want 50", m.Metrics().ReclaimCountFor(ReasonShutdown))
	}
	// Close is idempotent.
	if err := m.Close(context.Background()); err != nil {
		t.Fatalf("second close: %v", err)
	}
}

func TestAcquireAfterCloseFails(t *testing.T) {
	m := NewManager(Config{MaxLeases: 4})
	if err := m.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Acquire(context.Background(), "x", &testTransport{}); !errors.Is(err, ErrManagerClosed) {
		t.Fatalf("expected ErrManagerClosed, got %v", err)
	}
}

func TestCloseConcurrentWithAcquireDrains(t *testing.T) {
	m := NewManager(Config{MaxLeases: 10_000})
	var wg sync.WaitGroup
	for i := 0; i < 200; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, _ = m.Acquire(context.Background(), fmt.Sprintf("race-c-%d", i), &testTransport{})
		}(i)
	}
	if err := m.Close(context.Background()); err != nil {
		t.Fatalf("close under concurrent acquire: %v", err)
	}
	wg.Wait()
	if err := m.VerifyQuiescent(); err != nil {
		t.Fatalf("dangling after concurrent close: %v", err)
	}
}
