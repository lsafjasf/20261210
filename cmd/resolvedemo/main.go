// Command resolvedemo runs a short simulation of the dual-generation
// resolution service and prints the SLO report for the observable
// parallel-serving window.
package main

import (
	"fmt"
	"sync"
	"time"

	"resolver/resolver"
)

// demoSource publishes a new address generation every 600ms.
type demoSource struct {
	mu   sync.Mutex
	seq  uint64
	last time.Time
}

func (s *demoSource) Fetch(time.Time) (*resolver.Generation, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if time.Since(s.last) < 600*time.Millisecond {
		return nil, false
	}
	s.last = time.Now()
	s.seq++
	return &resolver.Generation{
		ID:        s.seq + 1,
		CreatedAt: time.Now(),
		Addrs: []resolver.Address{
			{Host: fmt.Sprintf("gen%d-a", s.seq+1), Port: 9001},
			{Host: fmt.Sprintf("gen%d-b", s.seq+1), Port: 9002},
			{Host: fmt.Sprintf("gen%d-c", s.seq+1), Port: 9003},
		},
	}, true
}

// demoProber fails one address for a while mid-run.
type demoProber struct {
	mu   sync.Mutex
	down map[string]bool
}

func (p *demoProber) Probe(a resolver.Address) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return !p.down[a.Key()]
}

func (p *demoProber) fail(key string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.down[key] = true
}

func main() {
	cfg := resolver.Config{
		RolloutStep:     0.2,
		RolloutInterval: 100 * time.Millisecond,
		RetireGrace:     500 * time.Millisecond,
	}
	r := resolver.New(cfg, &resolver.Generation{
		ID:        1,
		CreatedAt: time.Now(),
		Addrs: []resolver.Address{
			{Host: "gen1-a", Port: 9001},
			{Host: "gen1-b", Port: 9002},
		},
	})
	defer r.Close()

	prober := &demoProber{down: map[string]bool{}}
	hc := resolver.NewHealthChecker(r, prober, 200*time.Millisecond)
	defer hc.Close()

	// Baseline refresh every 700ms -> effective ~1s (30% fewer cycles).
	rf := resolver.NewRefresher(r, &demoSource{}, 700*time.Millisecond)
	defer rf.Close()

	// Inject an upstream failure during the run.
	go func() {
		time.Sleep(1600 * time.Millisecond)
		prober.fail("gen3-b:9002")
	}()

	stop := time.Now().Add(4 * time.Second)
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for time.Now().Before(stop) {
				_, _ = r.Resolve()
				time.Sleep(time.Millisecond)
			}
		}()
	}
	wg.Wait()

	rep := r.Metrics().Report()
	fmt.Println("=== dual-generation serving report ===")
	fmt.Printf("lookups (old/new gen)   : %d / %d\n", rep.LookupsOld, rep.LookupsNew)
	fmt.Printf("error-address hits      : %d (SLO: 0)\n", rep.ErrorHits)
	fmt.Printf("selection success rate  : %.5f (SLO: >= 0.999)\n", rep.SuccessRate)
	fmt.Printf("p99 added latency       : %v (SLO: <= 20ms)\n", rep.P99AddedLatency)
	fmt.Printf("max stale convergence   : %v (SLO: <= 5s)\n", rep.MaxConvergence)
	fmt.Printf("stale addresses evicted : %d\n", rep.StaleEvicted)
	fmt.Printf("generation rollovers    : %d\n", rep.GenerationSwaps)
	fmt.Printf("refresh cycles (done/skip): %d / %d (interval %v, 30%% fewer than baseline)\n",
		rep.Refreshes, rep.RefreshesSkipped, rf.Interval())
}
