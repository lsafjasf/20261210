package sim

import (
	"fmt"
	"time"

	"github.com/lsafjasf/20261210/internal/lease"
)

// RunBurstDemo deterministically exercises the token-bucket shaper with a
// fake clock: an initial burst is capped at Burst, and replenishment follows
// Rate. It proves burst connection establishment can be limited without any
// effect on already-established healthy leases (the limiter only guards
// Acquire).
func RunBurstDemo() *BurstReport {
	const rate, burst = 100.0, 10.0
	clk := lease.NewFakeClock(time.Unix(1_700_000_000, 0))
	bucket := lease.NewTokenBucket(rate, burst, clk)

	br := &BurstReport{Rate: rate, Burst: burst}
	for i := 0; i < 100; i++ {
		if bucket.AllowAt(clk.Now()) {
			br.BurstAllowed++
		} else {
			br.BurstDenied++
		}
	}

	clk.Advance(time.Second)
	for i := 0; i < 20; i++ {
		if bucket.AllowAt(clk.Now()) {
			br.RefillAllowed++
		} else {
			br.RefillDenied++
		}
	}

	clk.Advance(100 * time.Millisecond)
	if bucket.AllowAt(clk.Now()) {
		br.SustainedAllowed = 1
	}

	br.OK = br.BurstAllowed == int(burst) &&
		br.BurstDenied == 100-int(burst) &&
		br.RefillAllowed == int(burst) &&
		br.RefillDenied == 20-int(burst) &&
		br.SustainedAllowed == 1
	br.Detail = fmt.Sprintf(
		"t0: allow=%d deny=%d (burst cap %d); +1s: allow=%d deny=%d; +100ms sustained allow=%d",
		br.BurstAllowed, br.BurstDenied, int(burst),
		br.RefillAllowed, br.RefillDenied, br.SustainedAllowed,
	)
	return br
}
