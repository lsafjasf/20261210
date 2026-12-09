package resolver

import (
	"sync"
	"testing"
	"time"
)

// scriptedProber lets tests flip address health deterministically.
type scriptedProber struct {
	mu   sync.Mutex
	down map[string]bool
}

func newScriptedProber() *scriptedProber { return &scriptedProber{down: map[string]bool{}} }

func (p *scriptedProber) setDown(k string, down bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if down {
		p.down[k] = true
	} else {
		delete(p.down, k)
	}
}

func (p *scriptedProber) Probe(a Address) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return !p.down[a.Key()]
}

func gen(id uint64, hosts ...string) *Generation {
	g := &Generation{ID: id, CreatedAt: time.Now()}
	for i, h := range hosts {
		g.Addrs = append(g.Addrs, Address{Host: h, Port: 8000 + i})
	}
	return g
}

func fastConfig() Config {
	return Config{
		RolloutStep:     0.25,
		RolloutInterval: 20 * time.Millisecond,
		RetireGrace:     120 * time.Millisecond,
	}
}

// Parallel window: while 0 < newWeight < 1 both generations must
// serve traffic; afterwards the old generation is retired.
func TestParallelServingAndPhaseOut(t *testing.T) {
	r := New(fastConfig(), gen(1, "a1", "a2"))
	defer r.Close()
	prober := newScriptedProber()
	hc := NewHealthChecker(r, prober, 20*time.Millisecond)
	defer hc.Close()

	r.Publish(gen(2, "b1", "b2"))

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		rep := r.Metrics().Report()
		if rep.LookupsOld > 0 && rep.LookupsNew > 0 {
			break
		}
		r.Resolve()
	}
	rep := r.Metrics().Report()
	if rep.LookupsOld == 0 || rep.LookupsNew == 0 {
		t.Fatalf("parallel window not observed: old=%d new=%d", rep.LookupsOld, rep.LookupsNew)
	}

	// Wait for retirement of the old generation.
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		oldID, _, w := r.Generations()
		if oldID == 0 && w == 1 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	oldID, _, _ := r.Generations()
	t.Fatalf("old generation not retired, still serving gen %d", oldID)
}

// Error-address hits must be zero and healthy selection >= 99.9%,
// even while half of the addresses are failing.
func TestZeroErrorHitsAndSuccessRate(t *testing.T) {
	r := New(fastConfig(), gen(1, "a1", "a2", "a3", "a4"))
	defer r.Close()
	prober := newScriptedProber()
	prober.setDown(Address{Host: "a1", Port: 8000}.Key(), true)
	prober.setDown(Address{Host: "a2", Port: 8001}.Key(), true)
	hc := NewHealthChecker(r, prober, 20*time.Millisecond)
	defer hc.Close()

	time.Sleep(60 * time.Millisecond) // let health state propagate

	const n = 20000
	for i := 0; i < n; i++ {
		addr, err := r.Resolve()
		if err != nil {
			continue // counted as selectFail inside metrics
		}
		if addr.Host == "a1" || addr.Host == "a2" {
			t.Fatalf("resolver returned known-bad address %v", addr)
		}
	}
	rep := r.Metrics().Report()
	if rep.ErrorHits != 0 {
		t.Fatalf("error-address hits = %d, want 0", rep.ErrorHits)
	}
	if rep.SuccessRate < 0.999 {
		t.Fatalf("success rate = %.5f, want >= 0.999", rep.SuccessRate)
	}
	if rep.P99AddedLatency > 20*time.Millisecond {
		t.Fatalf("p99 added latency = %v, want <= 20ms", rep.P99AddedLatency)
	}
}

// Stale convergence: once an address fails, it must be excluded from
// serving within 5 seconds.
func TestStaleConvergence(t *testing.T) {
	r := New(fastConfig(), gen(1, "a1", "a2"))
	defer r.Close()
	prober := newScriptedProber()
	hc := NewHealthChecker(r, prober, 50*time.Millisecond)
	defer hc.Close()

	bad := Address{Host: "a1", Port: 8000}.Key()
	t0 := time.Now()
	prober.setDown(bad, true)

	deadline := t0.Add(5 * time.Second)
	for {
		s := r.snap.Load()
		if !s.healthy(bad) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("stale address still served after %v", time.Since(t0))
		}
		time.Sleep(5 * time.Millisecond)
	}
	if got := time.Since(t0); got > 5*time.Second {
		t.Fatalf("convergence took %v, want <= 5s", got)
	} else {
		t.Logf("converged in %v", got)
	}
}

// Refresh frequency: effective interval must be baseline/0.7, i.e.
// 30% fewer refresh cycles per unit time.
func TestRefreshFrequencyReduction(t *testing.T) {
	base := 100 * time.Millisecond
	got := BaselineIntervalFor(base)
	want := time.Duration(float64(base) / 0.7)
	if got != want {
		t.Fatalf("interval = %v, want %v", got, want)
	}
	freqBase := float64(time.Second) / float64(base)
	freqGot := float64(time.Second) / float64(got)
	if ratio := freqGot / freqBase; ratio < 0.69 || ratio > 0.71 {
		t.Fatalf("refresh frequency ratio = %.3f, want ~0.70", ratio)
	}
}

// countingSource changes the generation on every fetch.
type countingSource struct {
	mu  sync.Mutex
	seq uint64
}

func (s *countingSource) Fetch(time.Time) (*Generation, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seq++
	return gen(s.seq+1, "u1", "u2"), true
}

// End-to-end simulation: parallel serving, phase-out, failures and
// refresh reduction all observed through the metrics window.
func TestSimulationSLOs(t *testing.T) {
	r := New(fastConfig(), gen(1, "a1", "a2", "a3"))
	defer r.Close()
	prober := newScriptedProber()
	hc := NewHealthChecker(r, prober, 30*time.Millisecond)
	defer hc.Close()
	src := &countingSource{}
	rf := NewRefresher(r, src, 70*time.Millisecond) // effective ~100ms
	defer rf.Close()

	stop := time.Now().Add(1500 * time.Millisecond)
	go func() {
		time.Sleep(400 * time.Millisecond)
		prober.setDown(Address{Host: "u1", Port: 8000}.Key(), true)
	}()
	for time.Now().Before(stop) {
		r.Resolve()
	}

	rep := r.Metrics().Report()
	t.Logf("report: %+v", rep)
	if rep.ErrorHits != 0 {
		t.Fatalf("error hits = %d, want 0", rep.ErrorHits)
	}
	if rep.SuccessRate < 0.999 {
		t.Fatalf("success rate = %.5f, want >= 0.999", rep.SuccessRate)
	}
	if rep.P99AddedLatency > 20*time.Millisecond {
		t.Fatalf("p99 added latency = %v, want <= 20ms", rep.P99AddedLatency)
	}
	if rep.GenerationSwaps == 0 {
		t.Fatal("no generation rollover observed")
	}
	if rep.Refreshes == 0 {
		t.Fatal("no refreshes observed")
	}
}
