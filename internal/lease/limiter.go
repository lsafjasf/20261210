package lease

import (
	"context"
	"sync"
	"time"
)

// TokenBucket is a token-bucket admission shaper. A zero rate disables the
// limiter (every acquisition is allowed). It supports both wall-clock Wait
// (production) and deterministic AllowAt (simulation/tests).
type TokenBucket struct {
	mu       sync.Mutex
	rate     float64 // tokens replenished per second
	capacity float64 // max burst size
	tokens   float64
	last     time.Time
	clock    Clock
}

// NewTokenBucket creates a bucket. rate <= 0 means unlimited.
func NewTokenBucket(ratePerSecond, burst float64, clock Clock) *TokenBucket {
	if clock == nil {
		clock = RealClock{}
	}
	if burst <= 0 {
		burst = ratePerSecond
	}
	return &TokenBucket{
		rate:     ratePerSecond,
		capacity: burst,
		tokens:   burst,
		last:     clock.Now(),
		clock:    clock,
	}
}

// Enabled reports whether shaping is active.
func (b *TokenBucket) Enabled() bool { return b != nil && b.rate > 0 }

// AllowAt consumes one token at an explicit time. It never blocks.
func (b *TokenBucket) AllowAt(now time.Time) bool {
	if !b.Enabled() {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refillLocked(now)
	if b.tokens >= 1 {
		b.tokens--
		return true
	}
	return false
}

// Allow is AllowAt using the configured clock.
func (b *TokenBucket) Allow() bool { return b.AllowAt(b.clock.Now()) }

// Wait blocks until a token is available or ctx is done.
func (b *TokenBucket) Wait(ctx context.Context) error {
	if !b.Enabled() {
		return nil
	}
	for {
		b.mu.Lock()
		now := b.clock.Now()
		b.refillLocked(now)
		if b.tokens >= 1 {
			b.tokens--
			b.mu.Unlock()
			return nil
		}
		need := 1 - b.tokens
		wait := time.Duration(need / b.rate * float64(time.Second))
		b.mu.Unlock()

		if wait <= 0 {
			wait = time.Millisecond
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (b *TokenBucket) refillLocked(now time.Time) {
	elapsed := now.Sub(b.last).Seconds()
	if elapsed > 0 {
		b.tokens += elapsed * b.rate
		if b.tokens > b.capacity {
			b.tokens = b.capacity
		}
		b.last = now
	}
}

// Tokens returns the current token count (diagnostics).
func (b *TokenBucket) Tokens() float64 {
	if !b.Enabled() {
		return -1
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refillLocked(b.clock.Now())
	return b.tokens
}
