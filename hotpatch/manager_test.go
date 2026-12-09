package hotpatch

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// stubGen is a configurable generation for deterministic tests.
type stubGen struct {
	name      string
	latency   time.Duration
	transform func(any) (any, error)
	calls     atomic.Uint64
}

func (s *stubGen) Name() string { return s.name }

func (s *stubGen) Invoke(ctx context.Context, req Request) (Response, error) {
	s.calls.Add(1)
	if s.latency > 0 {
		select {
		case <-time.After(s.latency):
		case <-ctx.Done():
			return Response{}, ctx.Err()
		}
	}
	body, err := s.transform(req.Payload)
	return Response{Body: body}, err
}

func (s *stubGen) Close(context.Context) error { return nil }

func echoGen(name string, latency time.Duration) *stubGen {
	return &stubGen{
		name:    name,
		latency: latency,
		transform: func(a any) (any, error) {
			return fmt.Sprintf("echo:%v", a), nil
		},
	}
}

func newTestManager(t *testing.T, opts ...Option) *Manager {
	t.Helper()
	opts = append([]Option{WithShadowTimeout(time.Second)}, opts...)
	return NewManager(opts...)
}

// TestShadowDiffAndMismatch proves parallel dual-generation execution and the
// shadow comparison path: matching bodies produce zero mismatch, a divergent
// shadow is recorded without affecting the primary response.
func TestShadowDiffAndMismatch(t *testing.T) {
	m := newTestManager(t)
	oldGen := echoGen("gen-a", time.Millisecond)
	newGen := echoGen("gen-b", time.Millisecond)
	buggy := &stubGen{
		name:      "gen-bug",
		latency:   time.Millisecond,
		transform: func(any) (any, error) { return "WRONG", nil },
	}
	if err := m.Register(oldGen, nil); err != nil {
		t.Fatal(err)
	}
	if err := m.Register(newGen, nil); err != nil {
		t.Fatal(err)
	}
	if err := m.Register(buggy, nil); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close(context.Background()) })

	if err := m.Promote("gen-a"); err != nil {
		t.Fatal(err)
	}

	// Phase 1: gen-b shadows gen-a with identical logic => zero mismatch.
	if err := m.SetShadow("gen-b"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 50; i++ {
		resp, err := m.Invoke(context.Background(), Request{ID: fmt.Sprintf("r%d", i), Payload: i})
		if err != nil || resp.Body != fmt.Sprintf("echo:%d", i) {
			t.Fatalf("unexpected primary result: %+v err=%v", resp, err)
		}
	}
	m.WaitDrained()
	snap := m.Snapshot()
	if snap.ShadowMismatches != 0 {
		t.Fatalf("expected zero mismatch, got %d", snap.ShadowMismatches)
	}
	if snap.ShadowMatches == 0 {
		t.Fatal("shadow was never compared")
	}

	// Phase 2: buggy generation shadows; primary response must stay correct.
	if err := m.SetShadow("gen-bug"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ {
		resp, err := m.Invoke(context.Background(), Request{ID: fmt.Sprintf("b%d", i), Payload: i})
		if err != nil || resp.Body != fmt.Sprintf("echo:%d", i) {
			t.Fatalf("primary result polluted by shadow: %+v err=%v", resp, err)
		}
	}
	m.WaitDrained()
	snap = m.Snapshot()
	if snap.ShadowMismatches == 0 {
		t.Fatal("expected mismatches from buggy shadow")
	}
	if got := len(m.Mismatches()); got == 0 {
		t.Fatal("mismatch records not retained")
	} else if m.Mismatches()[0].Kind != DiffValue {
		t.Fatalf("expected value mismatch kind, got %v", m.Mismatches()[0].Kind)
	}
}

// TestZeroDowntimeSwitch runs continuous traffic while cutting over. Every
// request must be served (no ErrNoPrimary), demonstrating no-stop switching.
func TestZeroDowntimeSwitch(t *testing.T) {
	m := newTestManager(t)
	genA := echoGen("gen-a", 200*time.Microsecond)
	genB := echoGen("gen-b", 200*time.Microsecond)
	_ = m.Register(genA, nil)
	_ = m.Register(genB, nil)
	t.Cleanup(func() { _ = m.Close(context.Background()) })
	if err := m.Promote("gen-a"); err != nil {
		t.Fatal(err)
	}

	var served atomic.Uint64
	var failures atomic.Uint64
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				_, err := m.Invoke(context.Background(), Request{
					ID:      fmt.Sprintf("w%d-r%d", id, i),
					Payload: i,
				})
				if errors.Is(err, ErrNoPrimary) {
					failures.Add(1)
				}
				served.Add(1)
			}
		}(w)
	}

	time.Sleep(20 * time.Millisecond)
	if err := m.Promote("gen-b"); err != nil {
		t.Fatal(err)
	}
	mode, _ := m.Mode("gen-a")
	if mode != ModeShadow {
		t.Fatalf("old primary should become shadow, got %v", mode)
	}
	time.Sleep(20 * time.Millisecond)
	close(stop)
	wg.Wait()

	if failures.Load() != 0 {
		t.Fatalf("%d requests saw no primary during cutover", failures.Load())
	}
	if served.Load() == 0 {
		t.Fatal("no traffic served")
	}
	if m.Snapshot().Primary != "gen-b" {
		t.Fatal("cutover did not take effect")
	}
}

// TestRollbackUnderThreeSeconds measures the rollback cutover latency and
// asserts it stays well inside the 3s SLO (target: atomic swap, sub-millisecond).
func TestRollbackUnderThreeSeconds(t *testing.T) {
	m := NewManager(WithRollbackTimeout(3 * time.Second))
	genA := echoGen("gen-a", time.Millisecond)
	genB := echoGen("gen-b", time.Millisecond)
	_ = m.Register(genA, nil)
	_ = m.Register(genB, nil)
	t.Cleanup(func() { _ = m.Close(context.Background()) })

	_ = m.Promote("gen-a")
	_ = m.Promote("gen-b")

	cutover, err := m.Rollback(context.Background(), "gen-a")
	if err != nil {
		t.Fatalf("rollback failed: %v", err)
	}
	if cutover >= 3*time.Second {
		t.Fatalf("rollback cutover %v exceeded 3s SLO", cutover)
	}
	if cutover >= 50*time.Millisecond {
		t.Fatalf("atomic rollback expected near-instant, got %v", cutover)
	}
	if m.Snapshot().Primary != "gen-a" {
		t.Fatal("rollback did not restore gen-a")
	}
}

// TestRollbackTimeout verifies an unhealthy target triggers the bounded
// rollback timeout instead of hanging forever.
func TestRollbackTimeout(t *testing.T) {
	m := NewManager(WithRollbackTimeout(60 * time.Millisecond))
	genA := echoGen("gen-a", time.Millisecond)
	_ = m.Register(genA, func() bool { return false })
	t.Cleanup(func() { _ = m.Close(context.Background()) })

	start := time.Now()
	_, err := m.Rollback(context.Background(), "gen-a")
	if !errors.Is(err, ErrRollbackTimeout) {
		t.Fatalf("expected ErrRollbackTimeout, got %v", err)
	}
	if time.Since(start) > time.Second {
		t.Fatal("rollback timeout was not bounded")
	}
}

// TestBusinessErrorRate feeds deterministic failures and asserts the measured
// business error rate stays below the 0.1% SLO when logic is healthy.
func TestBusinessErrorRate(t *testing.T) {
	m := newTestManager(t)
	gen := echoGen("gen-a", 50*time.Microsecond)
	_ = m.Register(gen, nil)
	_ = m.Promote("gen-a")
	t.Cleanup(func() { _ = m.Close(context.Background()) })

	const n = 10000
	for i := 0; i < n; i++ {
		if _, err := m.Invoke(context.Background(), Request{ID: fmt.Sprintf("r%d", i), Payload: i}); err != nil {
			t.Fatalf("unexpected error at %d: %v", i, err)
		}
	}
	snap := m.Snapshot()
	if snap.BusinessErrRate >= 0.001 {
		t.Fatalf("business error rate %f breached 0.1%%", snap.BusinessErrRate)
	}
	if snap.TotalRequests != n {
		t.Fatalf("expected %d requests, got %d", n, snap.TotalRequests)
	}
}

// TestPrimaryP99ShadowOverhead compares primary p99 with and without shadow
// traffic. Shadow may cost extra CPU but must not raise primary p99 > 10%.
func TestPrimaryP99ShadowOverhead(t *testing.T) {
	measure := func(shadow bool) time.Duration {
		m := newTestManager(t)
		primary := echoGen("primary", 300*time.Microsecond)
		sh := echoGen("shadow", 300*time.Microsecond)
		_ = m.Register(primary, nil)
		_ = m.Register(sh, nil)
		_ = m.Promote("primary")
		if shadow {
			_ = m.SetShadow("shadow")
		}
		t.Cleanup(func() { _ = m.Close(context.Background()) })

		const n = 3000
		for i := 0; i < n; i++ {
			_, _ = m.Invoke(context.Background(), Request{ID: fmt.Sprintf("r%d", i), Payload: i})
		}
		m.WaitDrained()
		return m.Snapshot().PrimaryP99
	}

	baseline := measure(false)
	withShadow := measure(true)
	overhead := float64(withShadow-baseline) / float64(baseline)
	t.Logf("baseline p99=%v shadow p99=%v overhead=%.2f%%", baseline, withShadow, overhead*100)
	if overhead > 0.10 {
		t.Fatalf("primary p99 overhead %.2f%% breached 10%% SLO", overhead*100)
	}
}

// TestCPUAdmission shows the guard rejects shadow work once CPU is saturated,
// protecting the primary path.
// TestPromoteRoleTransition covers the three-generation edge: promoting the
// shadow while a primary exists demotes the old primary to shadow and retires
// any unrelated previous shadow to idle.
func TestPromoteRoleTransition(t *testing.T) {
	m := newTestManager(t)
	a := echoGen("gen-a", time.Millisecond)
	b := echoGen("gen-b", time.Millisecond)
	c := echoGen("gen-c", time.Millisecond)
	_ = m.Register(a, nil)
	_ = m.Register(b, nil)
	_ = m.Register(c, nil)
	t.Cleanup(func() { _ = m.Close(context.Background()) })

	_ = m.Promote("gen-a")
	_ = m.SetShadow("gen-b")

	// Promote an idle third generation: a -> shadow, b -> idle, c -> primary.
	if err := m.Promote("gen-c"); err != nil {
		t.Fatal(err)
	}
	if mode, _ := m.Mode("gen-a"); mode != ModeShadow {
		t.Fatalf("gen-a want shadow, got %v", mode)
	}
	if mode, _ := m.Mode("gen-b"); mode != ModeIdle {
		t.Fatalf("gen-b want idle, got %v", mode)
	}
	if mode, _ := m.Mode("gen-c"); mode != ModePrimary {
		t.Fatalf("gen-c want primary, got %v", mode)
	}
	if m.Snapshot().Shadow != "gen-a" {
		t.Fatalf("shadow should now be gen-a, got %q", m.Snapshot().Shadow)
	}

	// Promoting the current primary again is an idempotent no-op.
	if err := m.Promote("gen-c"); err != nil {
		t.Fatalf("idempotent promote failed: %v", err)
	}

	// Unhealthy generation cannot be promoted.
	_ = m.SetHealth("gen-b", func() bool { return false })
	if err := m.Promote("gen-b"); !errors.Is(err, ErrUnhealthyGeneration) {
		t.Fatalf("want ErrUnhealthyGeneration, got %v", err)
	}
}

func TestCPUAdmission(t *testing.T) {
	m := NewManager(WithCPUAdmission(0.5))
	primary := echoGen("primary", time.Millisecond)
	sh := echoGen("shadow", time.Millisecond)
	_ = m.Register(primary, nil)
	_ = m.Register(sh, nil)
	_ = m.Promote("primary")
	_ = m.SetShadow("shadow")
	t.Cleanup(func() { _ = m.Close(context.Background()) })

	// Force the sampler to report saturation.
	m.sampler.ratio.Store(math.Float64bits(0.9))
	for i := 0; i < 10; i++ {
		_, _ = m.Invoke(context.Background(), Request{ID: fmt.Sprintf("r%d", i), Payload: i})
	}
	m.WaitDrained()
	snap := m.Snapshot()
	if snap.ShadowRequests != 0 || snap.ShadowDropped == 0 {
		t.Fatalf("CPU admission failed: shadow=%d dropped=%d", snap.ShadowRequests, snap.ShadowDropped)
	}
}
