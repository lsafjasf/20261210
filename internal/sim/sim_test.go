package sim

import (
	"context"
	"testing"
	"time"
)

// raceOptions relaxes timing-sensitive windows under the race detector, whose
// instrumentation slows atomic/mutex operations by an order of magnitude.
// The SLO thresholds themselves are unchanged.
func raceOptions() Options {
	o := DefaultOptions()
	o.IdleTimeout = 2 * time.Second
	o.SweepInterval = 200 * time.Millisecond
	o.HeartbeatInterval = 40 * time.Millisecond
	o.Warmup = 500 * time.Millisecond
	o.StableWindow = 800 * time.Millisecond
	o.AdmissionTimeout = 5 * time.Second
	return o
}

// TestFullScaleSLO runs the acceptance-scale 100k workload inside `go test`
// and asserts every requirement: >=99.9% connect success, zero erroneous
// reclaims, zero dangling leases, reclaim within 10s, p99 <= 200ms, healthy
// connections untouched and burst shaping working.
func TestFullScaleSLO(t *testing.T) {
	if testing.Short() {
		t.Skip("full-scale simulation skipped in -short mode")
	}
	opt := DefaultOptions()
	if raceDetectorEnabled {
		opt = raceOptions()
	}
	report, err := Run(context.Background(), opt)
	if err != nil {
		t.Fatalf("run simulation: %v", err)
	}
	if !report.Pass {
		t.Logf("\n%s", report.String())
		for _, v := range report.Violations {
			t.Errorf("audit violation: %s", v)
		}
		for _, e := range report.PhaseErrors {
			t.Errorf("phase error: %s", e)
		}
		t.Fatal("full-scale SLO report did not pass")
	}
	t.Logf("success=%.4f%% p99=%s reclaimMax=%s violations=%d dangling=%d total=%s",
		report.WaveSuccessRate()*100, report.WaveLatency.P99, report.ReclaimLatency.Max,
		report.ErroneousReclaims, report.DanglingLeases, report.TotalWall)
}

func TestSmallScaleSLO(t *testing.T) {
	opt := SmallOptions()
	if raceDetectorEnabled {
		opt.IdleTimeout = 200 * time.Millisecond
		opt.SweepInterval = 40 * time.Millisecond
		opt.HeartbeatInterval = 10 * time.Millisecond
		opt.Warmup = 100 * time.Millisecond
		opt.StableWindow = 200 * time.Millisecond
		opt.AdmissionTimeout = 5 * time.Second
	}
	report, err := Run(context.Background(), opt)
	if err != nil {
		t.Fatalf("run small simulation: %v", err)
	}
	if !report.Pass {
		t.Logf("\n%s", report.String())
		t.Fatal("small-scale SLO report did not pass")
	}
}

func TestBurstDemoDeterministic(t *testing.T) {
	b := RunBurstDemo()
	if !b.OK {
		t.Fatalf("burst demo failed: %s", b.Detail)
	}
}
