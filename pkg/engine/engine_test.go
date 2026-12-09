package engine

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func testEngine(t *testing.T) *Engine {
	t.Helper()
	e, err := New(Config{
		Workers: 8, QueueDepth: 64,
		ReapInterval: 10 * time.Millisecond, ReapGrace: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(e.Shutdown)
	return e
}

func TestSubmitRequiresRegisteredOwner(t *testing.T) {
	e := testEngine(t)
	_, err := e.Submit(context.Background(), SubmitOptions{OwnerID: "nobody"},
		func(context.Context) error { return nil }, true)
	if !errors.Is(err, errOwnerUnknown) {
		t.Fatalf("expected errOwnerUnknown, got %v", err)
	}
	if err := e.RegisterOwner("a"); err != nil {
		t.Fatal(err)
	}
	_, err = e.Submit(context.Background(), SubmitOptions{OwnerID: "a"},
		func(context.Context) error { return nil }, true)
	if err != nil {
		t.Fatalf("attributed submit failed: %v", err)
	}
}

func TestRetireOwnerReclaimsUnits(t *testing.T) {
	e := testEngine(t)
	if err := e.RegisterOwner("o1"); err != nil {
		t.Fatal(err)
	}
	block := make(chan struct{})

	for i := 0; i < 5; i++ {
		_, err := e.Submit(context.Background(), SubmitOptions{OwnerID: "o1", Name: "work"},
			func(ctx context.Context) error {
				select {
				case <-block:
				case <-ctx.Done():
					return ctx.Err()
				}
				return nil
			}, true)
		if err != nil {
			t.Fatal(err)
		}
	}
	// Pending unit queued behind the five blocked workers (8 workers though,
	// so it may run too — either way it must be cancelled and not leak).
	_, err := e.Submit(context.Background(), SubmitOptions{OwnerID: "o1", Name: "queued"},
		func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }, true)
	if err != nil {
		t.Fatal(err)
	}

	if err := e.RetireOwner("o1"); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		s := e.Snapshot()
		if s.OrphansReclaimed == 6 && s.OutstandingOrphans == 0 && s.Stuck == 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	s := e.Snapshot()
	if s.OrphansReclaimed != 6 || s.OutstandingOrphans != 0 {
		t.Fatalf("orphans not fully reclaimed: %+v", s)
	}
	if s.Stuck != 0 || s.ReapDeadlineMissed != 0 {
		t.Fatalf("reaper violations: %+v", s)
	}

	// Retired owners reject new work.
	if _, err := e.Submit(context.Background(), SubmitOptions{OwnerID: "o1"},
		func(context.Context) error { return nil }, true); !errors.Is(err, errOwnerRetired) {
		t.Fatalf("expected errOwnerRetired, got %v", err)
	}
}

func TestLineageSnapshotTreeAndOrphanVisibility(t *testing.T) {
	e := testEngine(t)
	if err := e.RegisterOwner("fam"); err != nil {
		t.Fatal(err)
	}
	block := make(chan struct{})
	root, err := e.Submit(context.Background(), SubmitOptions{OwnerID: "fam", Name: "root"},
		func(ctx context.Context) error { <-block; return ctx.Err() }, true)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if _, err := e.Spawn(context.Background(), root, "child",
			func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }, true); err != nil {
			t.Fatal(err)
		}
	}

	var lin Lineage
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		lin = e.LineageSnapshot()
		if len(lin.Owners) == 1 && lin.Owners[0].LiveUnits == 4 && lin.RunningUnits >= 1 {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	if len(lin.Owners) != 1 || lin.Owners[0].LiveUnits != 4 {
		t.Fatalf("lineage mismatch: %+v", lin)
	}
	ov := lin.Owners[0]
	if len(ov.Units) != 1 || ov.Units[0].Name != "root" || len(ov.Units[0].Children) != 3 {
		t.Fatalf("tree edges wrong: %+v", ov.Units)
	}

	if err := e.RetireOwner("fam"); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		lin = e.LineageSnapshot()
		if lin.OutstandingOrphans == 0 && lin.DetachedThreads == 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if lin.DetachedThreads != 0 || lin.OutstandingOrphans != 0 {
		t.Fatalf("detached/orphan leak: %+v", lin)
	}
	close(block)
}

func TestReapGraceCappedAt30s(t *testing.T) {
	_, err := New(Config{Workers: 1, ReapInterval: time.Millisecond, ReapGrace: 31 * time.Second})
	if err == nil || !strings.Contains(err.Error(), "30s") {
		t.Fatalf("expected grace cap error, got %v", err)
	}
}

func TestNonBlockingSubmitRejectsWhenSaturated(t *testing.T) {
	e, err := New(Config{Workers: 1, QueueDepth: 1, ReapInterval: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Shutdown()
	if err := e.RegisterOwner("s"); err != nil {
		t.Fatal(err)
	}
	block := make(chan struct{})
	work := func(ctx context.Context) error {
		select {
		case <-block:
		case <-ctx.Done():
		}
		return nil
	}
	for i := 0; i < 2; i++ { // worker + queue slot
		if _, err := e.Submit(context.Background(), SubmitOptions{OwnerID: "s"}, work, true); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := e.Submit(context.Background(), SubmitOptions{OwnerID: "s"}, work, false); !errors.Is(err, ErrRejected) {
		t.Fatalf("expected ErrRejected, got %v", err)
	}
	close(block)
}

func TestInlineOnSaturateRunsWorkWithoutRejection(t *testing.T) {
	e, err := New(Config{
		Workers: 1, QueueDepth: 1, ReapInterval: time.Millisecond,
		InlineOnSaturate: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Shutdown()
	if err := e.RegisterOwner("s"); err != nil {
		t.Fatal(err)
	}
	block := make(chan struct{})
	stall := func(ctx context.Context) error {
		select {
		case <-block:
		case <-ctx.Done():
		}
		return nil
	}
	for i := 0; i < 2; i++ {
		if _, err := e.Submit(context.Background(), SubmitOptions{OwnerID: "s"}, stall, true); err != nil {
			t.Fatal(err)
		}
	}
	done := make(chan struct{})
	u, err := e.Submit(context.Background(), SubmitOptions{OwnerID: "s", Kind: UnitKindRequest},
		func(context.Context) error { close(done); return nil }, false)
	if err != nil {
		t.Fatalf("inline submit should not error: %v", err)
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("inline work did not run")
	}
	if u.State != StateDone {
		t.Fatalf("inline unit not done: %s", u.State)
	}
	if got := e.Snapshot().InlineRan; got != 1 {
		t.Fatalf("inline count = %d, want 1", got)
	}
	close(block)
}
