package main

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"worksetcache/internal/metrics"
)

type driver struct {
	cfg    Config
	client *http.Client

	// Live traffic shape, atomically swapped between phases.
	keyRange atomic.Int64 // exclusive upper bound of the active key range
	putRange atomic.Int64 // range used for writes

	latency *metrics.Histogram

	ok       atomic.Int64
	failed   atomic.Int64
	bytesRx  atomic.Int64
	retries  atomic.Int64
	errMu    sync.Mutex
	errKinds map[string]int
	stopping atomic.Bool

	sampler *sampler
}

func newDriver(cfg Config, client *http.Client) *driver {
	d := &driver{
		cfg:      cfg,
		client:   client,
		latency:  metrics.NewLatencyHistogram(),
		sampler:  newSampler(client, cfg.BaseURL),
		errKinds: make(map[string]int),
	}
	d.keyRange.Store(int64(cfg.WarmKeys))
	d.putRange.Store(int64(cfg.WarmKeys))
	return d
}

func (d *driver) waitHealthy(ctx context.Context) error {
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, d.cfg.BaseURL+"/healthz", nil)
		if resp, err := d.client.Do(req); err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
	return fmt.Errorf("healthz never became ready")
}

type phaseCounters struct {
	startOK   int64
	startFail int64
	start     time.Time
}

func (d *driver) mark() phaseCounters {
	return phaseCounters{
		startOK:   d.ok.Load(),
		startFail: d.failed.Load(),
		start:     time.Now(),
	}
}

func (d *driver) throughput(p phaseCounters) (rps float64, total int64) {
	elapsed := time.Since(p.start).Seconds()
	total = (d.ok.Load() - p.startOK) + (d.failed.Load() - p.startFail)
	if elapsed > 0 {
		rps = float64(total) / elapsed
	}
	return rps, total
}

// run executes all traffic phases while the sampler records RSS.
func (d *driver) run(ctx context.Context) (*Report, error) {
	d.sampler.start(ctx)
	defer d.sampler.stop()

	workerCtx, stopWorkers := context.WithCancel(ctx)
	var wg sync.WaitGroup
	ticker := d.newRateTicker(workerCtx)
	for i := 0; i < d.cfg.Workers; i++ {
		wg.Add(1)
		go d.worker(workerCtx, ticker, &wg, rand.Uint64())
	}

	rep := &Report{StartedAt: time.Now().Format(time.RFC3339Nano), Config: d.cfg}

	// Phase 0: ensure convergence exists but is idle during fill/baseline.
	d.setConvergence(false)

	d.runPhase("fill", d.cfg.PhaseFill, nil)
	d.runPhase("baseline", d.cfg.PhaseBaseline, func(pr *PhaseResult) {
		rep.BaselineRPS = pr.RPS
	})

	// Live toggle under continuous traffic: convergence must not reject requests.
	toggleAt := d.ok.Load()
	if !d.cfg.NoToggle {
		d.setConvergence(true)
	}

	// Traffic shift: only the small active set stays hot; everything else goes cold.
	d.keyRange.Store(int64(d.cfg.ActiveKeys))
	d.putRange.Store(int64(d.cfg.ActiveKeys))
	d.runPhase("shrink", d.cfg.PhaseShrink, func(pr *PhaseResult) {
		rep.CompactionRPS = pr.RPS
	})
	d.runPhase("stable", d.cfg.PhaseStable, nil)

	// Graceful drain: workers see the stopping signal, finish in-flight
	// requests, then return; the context is canceled only as a backstop.
	d.stopping.Store(true)
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
	}
	stopWorkers()
	<-done

	d.fillFromDriver(rep)
	rep.ToggleRequestsBefore = toggleAt
	rep.evaluate(d.cfg)
	return rep, nil
}

func (d *driver) runPhase(name string, dur time.Duration, capture func(*PhaseResult)) {
	d.sampler.tagPhase(name)
	p := d.mark()
	time.Sleep(dur)
	rps, total := d.throughput(p)
	pr := PhaseResult{Name: name, DurationSeconds: dur.Seconds(), RPS: rps, Total: total}
	if capture != nil {
		capture(&pr)
	}
}

func (d *driver) newRateTicker(ctx context.Context) <-chan struct{} {
	if d.cfg.RPS <= 0 {
		return nil
	}
	ch := make(chan struct{}, d.cfg.Workers)
	interval := time.Second / time.Duration(d.cfg.RPS)
	go func() {
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				select {
				case ch <- struct{}{}:
				default:
				}
			}
		}
	}()
	return ch
}

func (d *driver) setConvergence(on bool) {
	mode := "off"
	if on {
		mode = "on"
	}
	body := fmt.Sprintf(`{"mode":%q,"retain_for_ms":%d}`, mode, d.cfg.RetainFor.Milliseconds())
	req, _ := http.NewRequest(http.MethodPost, d.cfg.BaseURL+"/admin/convergence",
		strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	resp, err := d.client.Do(req)
	if err != nil {
		panic(fmt.Sprintf("set convergence: %v", err))
	}
	resp.Body.Close()
}
