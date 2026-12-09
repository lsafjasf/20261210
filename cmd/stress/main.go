// Stress harness for the lineage engine. It runs a sustained request load,
// continuously retires ownership scopes to generate orphans, then settles
// and asserts the four SLOs:
//
//  1. zero detached (unattributable) threads after settlement
//  2. CPU falls back within 110% of the measured idle baseline
//  3. request p99 latency <= 200ms
//  4. orphan reclaim may be deferred up to 30s; peak RSS <= 256MB
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"lineageengine/pkg/engine"
)

type thresholds struct {
	cpuPercent      float64
	p99Ms           float64
	reapDelayMaxSec float64
	peakRSSMB       float64
}

func main() {
	duration := flag.Duration("duration", 15*time.Second, "high-pressure phase duration")
	owners := flag.Int("owners", 40, "concurrent owner scopes")
	rps := flag.Int("rps", 4000, "sustained request rate")
	workers := flag.Int("workers", runtime.NumCPU()*16, "bounded worker pool size")
	queueDepth := flag.Int("queue", 4096, "bounded work queue depth")
	retireEvery := flag.Duration("retire-every", 250*time.Millisecond, "owner retirement interval")
	livePerOwner := flag.Int("live-per-owner", 2, "long-lived in-flight units maintained per owner")
	flag.Parse()

	limit := thresholds{
		cpuPercent:      110.0,
		p99Ms:           200.0,
		reapDelayMaxSec: 30.0,
		peakRSSMB:       256.0,
	}

	e, err := engine.New(engine.Config{
		Workers:          *workers,
		QueueDepth:       *queueDepth,
		ReapInterval:     25 * time.Millisecond,
		ReapGrace:        2 * time.Second, // well inside the 30s allowance
		InlineOnSaturate: true,            // backpressure instead of dropping work
	})
	if err != nil {
		log.Fatalf("engine: %v", err)
	}

	baselineCPU := measureBaselineCPU()
	fmt.Printf("baseline_cpu_percent=%.2f (one core=100%%); limit=%.0f%%\n", baselineCPU, limit.cpuPercent)

	stopRSS := trackPeakRSS()
	g0 := runtime.NumGoroutine()

	runPhase(e, *duration, *owners, *rps, *retireEvery, *livePerOwner)

	settle(e)
	peakRSS := stopRSS()

	report(e, baselineCPU, peakRSS, g0, limit)
}

// measureBaselineCPU samples process CPU with the engine idle but constructed.
func measureBaselineCPU() float64 {
	_, _ = engine.ProcessCPUPercent() // prime the sampler
	time.Sleep(500 * time.Millisecond)
	cpu, err := engine.ProcessCPUPercent()
	if err != nil {
		return 0
	}
	return cpu
}

// trackPeakRSS polls RSS until the returned stop function is called.
func trackPeakRSS() func() int64 {
	var peak atomic.Int64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		t := time.NewTicker(20 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				if rss, err := engine.ProcessRSSBytes(); err == nil {
					for {
						cur := peak.Load()
						if rss <= cur || peak.CompareAndSwap(cur, rss) {
							break
						}
					}
				}
			case <-stop:
				return
			}
		}
	}()
	return func() int64 {
		close(stop)
		wg.Wait()
		return peak.Load()
	}
}

// workItem simulates an I/O-bound request that cooperates with cancellation.
func workItem(ctx context.Context) error {
	wait := time.Duration(2+rand.IntN(8)) * time.Millisecond
	select {
	case <-time.After(wait):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// residentWork is a long-lived in-flight unit that only exits on cancellation,
// guaranteeing owner retirement always produces reclaimed orphans.
func residentWork(ctx context.Context) error {
	t := time.NewTicker(50 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-t.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
