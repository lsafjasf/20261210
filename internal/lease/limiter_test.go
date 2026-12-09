package lease

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestTokenBucketBurstAndRefill(t *testing.T) {
	clk := NewFakeClock(time.Unix(100, 0))
	b := NewTokenBucket(100, 10, clk)

	allowed := 0
	for i := 0; i < 100; i++ {
		if b.AllowAt(clk.Now()) {
			allowed++
		}
	}
	if allowed != 10 {
		t.Fatalf("burst allowed=%d want 10", allowed)
	}

	clk.Advance(time.Second)
	if !b.AllowAt(clk.Now()) {
		t.Fatal("refilled bucket should allow one token")
	}
	// Burst cap is 10: after refill + one consume, 9 remain; drain them.
	for i := 0; i < 9; i++ {
		if !b.AllowAt(clk.Now()) {
			t.Fatalf("expected remaining burst token at %d", i)
		}
	}
	if b.AllowAt(clk.Now()) {
		t.Fatal("bucket should be empty after draining")
	}

	clk.Advance(50 * time.Millisecond) // 5 tokens at 100/s
	for i := 0; i < 5; i++ {
		if !b.AllowAt(clk.Now()) {
			t.Fatalf("refill token %d not available", i)
		}
	}
}

func TestTokenBucketDisabledAlwaysAllows(t *testing.T) {
	b := NewTokenBucket(0, 0, nil)
	if !b.Enabled() {
		// Enabled returns false for rate<=0; Allow must still pass.
	}
	for i := 0; i < 10_000; i++ {
		if !b.Allow() {
			t.Fatal("disabled limiter rejected")
		}
	}
	if err := b.Wait(context.Background()); err != nil {
		t.Fatalf("disabled Wait: %v", err)
	}
}

func TestTokenBucketWaitRespectsCancel(t *testing.T) {
	b := NewTokenBucket(1, 1, RealClock{})
	if !b.Allow() {
		t.Fatal("initial token should be available")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := b.Wait(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestHistogramPercentiles(t *testing.T) {
	h := NewLatencyHistogram()
	for i := 1; i <= 100; i++ {
		h.Record(time.Duration(i) * time.Millisecond)
	}
	snap := h.Percentiles()
	if snap.Count != 100 {
		t.Fatalf("count=%d", snap.Count)
	}
	if snap.P50 < 40*time.Millisecond || snap.P50 > 60*time.Millisecond {
		t.Fatalf("p50=%s out of range", snap.P50)
	}
	if snap.P99 < 90*time.Millisecond {
		t.Fatalf("p99=%s too low", snap.P99)
	}
}
