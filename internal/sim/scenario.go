package sim

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lsafjasf/20261210/internal/lease"
)

// Options tunes the 100k-scale workload.
type Options struct {
	Clients           int
	HalfClose         int
	Reconnect         int
	Idle              int
	NewFill           int
	StaleProbes       int
	IdleTimeout       time.Duration
	SweepInterval     time.Duration
	AdmissionTimeout  time.Duration
	ReclaimSLA        time.Duration
	HeartbeatInterval time.Duration
	HeartbeatWorkers  int
	WaveConcurrency   int
	Warmup            time.Duration
	StableWindow      time.Duration
	SuccessTarget     float64
	P99Limit          time.Duration
}

// DefaultOptions is the acceptance-scale workload from the requirement.
func DefaultOptions() Options {
	return Options{
		Clients:           100_000,
		HalfClose:         10_000,
		Reconnect:         10_000,
		Idle:              10_000,
		NewFill:           20_000,
		StaleProbes:       200,
		IdleTimeout:       500 * time.Millisecond,
		SweepInterval:     50 * time.Millisecond,
		AdmissionTimeout:  2 * time.Second,
		ReclaimSLA:        10 * time.Second,
		HeartbeatInterval: 20 * time.Millisecond,
		HeartbeatWorkers:  16,
		WaveConcurrency:   1024,
		Warmup:            150 * time.Millisecond,
		StableWindow:      300 * time.Millisecond,
		SuccessTarget:     0.999,
		P99Limit:          200 * time.Millisecond,
	}
}

// SmallOptions is a fast deterministic-ish workload for unit tests.
func SmallOptions() Options {
	o := DefaultOptions()
	o.Clients = 2_000
	o.HalfClose = 200
	o.Reconnect = 200
	o.Idle = 200
	o.NewFill = 400
	o.StaleProbes = 20
	o.IdleTimeout = 40 * time.Millisecond
	o.SweepInterval = 10 * time.Millisecond
	o.AdmissionTimeout = time.Second
	o.HeartbeatInterval = 5 * time.Millisecond
	o.Warmup = 30 * time.Millisecond
	o.StableWindow = 60 * time.Millisecond
	return o
}

func (o *Options) normalize() {
	d := DefaultOptions()
	if o.Clients <= 0 {
		o.Clients = d.Clients
	}
	if o.HalfClose < 0 {
		o.HalfClose = 0
	}
	if o.Reconnect < 0 {
		o.Reconnect = 0
	}
	if o.Idle < 0 {
		o.Idle = 0
	}
	if o.HalfClose+o.Reconnect+o.Idle > o.Clients {
		o.Idle = o.Clients - o.HalfClose - o.Reconnect
		if o.Idle < 0 {
			o.HalfClose, o.Reconnect, o.Idle = 0, 0, o.Clients
		}
	}
	if o.NewFill <= 0 {
		o.NewFill = o.HalfClose + o.Idle
	}
	if o.StaleProbes > o.Reconnect {
		o.StaleProbes = o.Reconnect
	}
	if o.IdleTimeout <= 0 {
		o.IdleTimeout = d.IdleTimeout
	}
	if o.SweepInterval <= 0 {
		o.SweepInterval = d.SweepInterval
	}
	if o.AdmissionTimeout <= 0 {
		o.AdmissionTimeout = d.AdmissionTimeout
	}
	if o.ReclaimSLA <= 0 {
		o.ReclaimSLA = d.ReclaimSLA
	}
	if o.HeartbeatInterval <= 0 {
		o.HeartbeatInterval = d.HeartbeatInterval
	}
	if o.HeartbeatWorkers <= 0 {
		o.HeartbeatWorkers = d.HeartbeatWorkers
	}
	if o.WaveConcurrency <= 0 {
		o.WaveConcurrency = d.WaveConcurrency
	}
	if o.Warmup <= 0 {
		o.Warmup = d.Warmup
	}
	if o.StableWindow <= 0 {
		o.StableWindow = d.StableWindow
	}
	if o.SuccessTarget <= 0 {
		o.SuccessTarget = d.SuccessTarget
	}
	if o.P99Limit <= 0 {
		o.P99Limit = d.P99Limit
	}
}

// Run executes the full workload and returns an evaluated Report.
func Run(ctx context.Context, opt Options) (*Report, error) {
	opt.normalize()
	runStart := time.Now()

	report := &Report{Opt: opt}
	ledger := NewLedger()
	waveLatency := lease.NewSampleRecorder(opt.Clients)
	fillLatency := lease.NewSampleRecorder(opt.NewFill)
	reclaimLatency := lease.NewSampleRecorder(256)
	metrics := lease.NewMetrics()

	cfg := lease.Config{
		MaxLeases:        opt.Clients,
		IdleTimeout:      opt.IdleTimeout,
		SweepInterval:    opt.SweepInterval,
		ReclaimSLA:       opt.ReclaimSLA,
		AdmissionTimeout: opt.AdmissionTimeout,
		Mode:             lease.ModeOnline,
		Clock:            lease.RealClock{},
		Metrics:          metrics,
		OnEvent: func(ev lease.Event) {
			ledger.OnEvent(ev)
			if ev.Type == lease.EventReclaimed {
				reclaimLatency.Record(ev.ReclaimLatency)
			}
		},
	}
	m := lease.NewManager(cfg)
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	closed := false
	defer func() {
		if !closed {
			_ = m.Close(context.Background())
		}
	}()

	hN := opt.Clients - opt.HalfClose - opt.Reconnect - opt.Idle

	// Phase 0: the 100k concurrent connect wave. Capacity equals Clients so
	// every unique client gets a slot without waiting.
	waveStart := time.Now()
	allLeases, allConns, waveFailures := runWave(runCtx, m, opt.Clients, "c", waveLatency, opt.WaveConcurrency)
	report.WaveWall = time.Since(waveStart)
	report.ConnectAttempts = int64(opt.Clients)
	report.ConnectFailures = waveFailures
	report.WaveLatency = waveLatency.Percentiles()

	hLeases := allLeases[0:hN]
	pLeases := allLeases[hN : hN+opt.HalfClose]
	pConns := allConns[hN : hN+opt.HalfClose]
	rLeases := allLeases[hN+opt.HalfClose : hN+opt.HalfClose+opt.Reconnect]
	rConns := allConns[hN+opt.HalfClose : hN+opt.HalfClose+opt.Reconnect]
	iLeases := allLeases[hN+opt.HalfClose+opt.Reconnect:]

	// Heartbeats keep every wave lease fresh until its scenario phase; the
	// idle group is excluded explicitly in Phase 3.
	hb := startHeartbeat(allLeases, opt.HeartbeatInterval, opt.HeartbeatWorkers)
	defer hb.Stop()
	time.Sleep(opt.Warmup)

	// Phase 1: client half-close (FIN/EOF) -> fast event-driven reclaim.
	phaseStart := time.Now()
	for idx, l := range pLeases {
		if l == nil {
			continue
		}
		signalAt := time.Now()
		ledger.MarkHalfClose(l.ID(), signalAt)
		if err := m.HandleHalfClose(l.ID(), l.Fence()); err != nil {
			report.PhaseErrors = append(report.PhaseErrors, fmt.Sprintf("half-close %d: %v", l.ID(), err))
		}
		if pConns[idx] != nil && pConns[idx].CloseCount() != 1 {
			report.ConnCloseMismatches++
		}
	}
	report.HalfCloseWall = time.Since(phaseStart)

	// Phase 2: duplicate reconnects -> generation replacement + slot transfer.
	rNew := make([]*lease.Lease, opt.Reconnect)
	rNewConns := make([]*FakeConn, opt.Reconnect)
	type reconnectPair struct {
		old     *lease.Lease
		new     *lease.Lease
		newConn *FakeConn
	}
	pairs := make([]reconnectPair, 0, opt.Reconnect)
	phaseStart = time.Now()
	for j, old := range rLeases {
		if old == nil {
			continue
		}
		conn := NewFakeConn(int64(1_000_000 + old.ID()))
		rNewConns[j] = conn
		nl, err := m.Acquire(runCtx, old.ClientID(), conn)
		if err != nil {
			report.ReconnectErrors++
			report.PhaseErrors = append(report.PhaseErrors, fmt.Sprintf("reconnect %s: %v", old.ClientID(), err))
			continue
		}
		rNew[j] = nl
		ledger.RecordReplacement(old.ID(), nl.ID())
		ledger.MarkProtected(nl.ID())
		pairs = append(pairs, reconnectPair{old: old, new: nl, newConn: conn})
		if rConns[j] != nil && rConns[j].CloseCount() != 1 {
			report.ConnCloseMismatches++
		}
	}
	report.ReconnectWall = time.Since(phaseStart)
	hb.AddBatch(rNew)

	// Stale-generation callbacks from old connections must be rejected by the
	// fence check and must never touch the healthy replacement.
	probeCount := opt.StaleProbes
	if probeCount > len(pairs) {
		probeCount = len(pairs)
	}
	for k := 0; k < probeCount; k++ {
		p := pairs[k]
		if err := m.ReclaimClient(p.old.ClientID(), p.old.Fence(), lease.ReasonClosed); !errors.Is(err, lease.ErrStaleFence) {
			report.StaleProbeFailures++
		}
		if err := m.Reclaim(p.old.ID(), p.old.Fence(), lease.ReasonClosed); !errors.Is(err, lease.ErrLeaseNotFound) {
			report.StaleProbeFailures++
		}
		if p.new.State() != lease.StateActive || p.newConn.Closed() {
			report.StaleProbeFailures++
		}
	}
	report.StaleProbesRun = int64(probeCount)

	// Phase 3: long-silent leases are reaped by the online sweep. Poll until
	// enough capacity is free for the refill wave (the 10s SLA bounds wait).
	m.Start(runCtx)
	// The idle group is the fixed tail of the wave slice; stop heartbeating it
	// so its silence is real and the sweep can reclaim it.
	hb.ExcludeTail(opt.Idle)
	for _, l := range iLeases {
		if l != nil {
			ledger.MarkTouch(l.ID(), l.LastActive())
		}
	}
	idleStart := time.Now()
	freeNeeded := opt.NewFill
	deadline := time.Now().Add(opt.ReclaimSLA)
	for m.Capacity()-m.SlotUsage() < freeNeeded {
		if time.Now().After(deadline) {
			report.IdleReclaimTimeout = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	for _, l := range iLeases {
		if l != nil && l.State() == lease.StateReclaimed {
			report.IdleReclaimed++
		}
	}
	report.IdleReclaimWall = time.Since(idleStart)

	// Phase 4: reallocated capacity admits a fresh connect wave.
	fillStart := time.Now()
	nLeases, nConns, fillFailures := runWave(runCtx, m, opt.NewFill, "n", fillLatency, opt.WaveConcurrency)
	report.FillWall = time.Since(fillStart)
	report.FillFailures = fillFailures
	report.FillLatency = fillLatency.Percentiles()
	for _, l := range nLeases {
		if l != nil {
			ledger.MarkProtected(l.ID())
		}
	}
	hb.AddBatch(nLeases)

	// Phase 5: healthy long connections keep receiving heartbeats and must
	// remain active and open through the whole churn window.
	time.Sleep(opt.StableWindow)
	hb.Stop()
	report.HealthyChecked = 0
	report.HealthyAlive = 0
	checkProtected := func(ls []*lease.Lease, cs []*FakeConn) {
		for i, l := range ls {
			if l == nil {
				continue
			}
			report.HealthyChecked++
			if l.State() == lease.StateActive && (cs == nil || cs[i] == nil || !cs[i].Closed()) {
				report.HealthyAlive++
			}
		}
	}
	checkProtected(hLeases, allConns[:hN])
	checkProtected(rNew, rNewConns)
	checkProtected(nLeases, nConns)
	if err := m.CheckIndexes(); err != nil {
		report.IndexError = err
	}

	// Shutdown drain: every remaining healthy lease is reclaimed exactly once.
	ledger.MarkShutdown(time.Now())
	closeCtx, closeCancel := context.WithTimeout(context.Background(), opt.ReclaimSLA)
	closeErr := m.Close(closeCtx)
	closeCancel()
	closed = true
	report.CloseError = closeErr

	acquired, reclaimed, byReason := ledger.Counts()
	report.AcquiredEvents = acquired
	report.ReclaimEvents = reclaimed
	report.ByReason = byReason
	report.Violations = ledger.Audit(opt.IdleTimeout, opt.ReclaimSLA)
	report.ErroneousReclaims = int64(len(report.Violations))
	report.DanglingLeases = acquired - reclaimed
	report.FenceRejected = metrics.FenceRejected.Load()
	report.SLAExceeded = metrics.ReclaimSLAExceed.Load()
	report.ReclaimLatency = reclaimLatency.Percentiles()
	report.TotalWall = time.Since(runStart)
	report.Burst = RunBurstDemo()
	report.Evaluate()
	return report, nil
}

// runWave drives n acquisitions through a bounded worker pool. The bounded
// concurrency models a real gateway arrival path (accept loop + session
// goroutines + paced client dialing) rather than spawning 100k goroutines in
// one tight loop; all n leases are held concurrently once the wave finishes.
func runWave(ctx context.Context, m *lease.Manager, n int, prefix string, rec *lease.SampleRecorder, concurrency int) ([]*lease.Lease, []*FakeConn, int64) {
	leases := make([]*lease.Lease, n)
	conns := make([]*FakeConn, n)
	var failures atomic.Int64
	var wg sync.WaitGroup
	if concurrency <= 0 || concurrency > n {
		concurrency = n
	}
	jobs := make(chan int, concurrency*2)
	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				conn := NewFakeConn(int64(len(prefix))*1_000_000 + int64(i))
				conns[i] = conn
				t0 := time.Now()
				l, err := m.Acquire(ctx, fmt.Sprintf("%s-%d", prefix, i), conn)
				rec.Record(time.Since(t0))
				if err != nil {
					failures.Add(1)
					continue
				}
				leases[i] = l
			}
		}()
	}
	for i := 0; i < n; i++ {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	return leases, conns, failures.Load()
}

// heartbeat periodically touches the protected healthy leases.
type heartbeatDriver struct {
	stop      chan struct{}
	wg        sync.WaitGroup
	once      sync.Once
	extrasMu  sync.RWMutex
	base      []*lease.Lease
	extras    []*lease.Lease
	baseLimit atomic.Int64
	workers   int
	interval  time.Duration
}

// startHeartbeat runs workers that each touch one stride shard of the lease
// set every interval, modeling per-connection keepalive traffic without one
// scanning goroutine becoming a bottleneck at 100k leases.
func startHeartbeat(base []*lease.Lease, interval time.Duration, workers int) *heartbeatDriver {
	if workers <= 0 {
		workers = 1
	}
	h := &heartbeatDriver{
		stop:     make(chan struct{}),
		base:     base,
		workers:  workers,
		interval: interval,
	}
	h.baseLimit.Store(int64(len(base)))
	for w := 0; w < workers; w++ {
		h.wg.Add(1)
		go h.runWorker(w)
	}
	return h
}

func (h *heartbeatDriver) runWorker(shard int) {
	defer h.wg.Done()
	ticker := time.NewTicker(h.interval)
	defer ticker.Stop()
	for {
		select {
		case <-h.stop:
			return
		case <-ticker.C:
			now := time.Now()
			limit := int(h.baseLimit.Load())
			h.extrasMu.RLock()
			extras := h.extras
			h.extrasMu.RUnlock()
			workers := h.workers
			for i := shard; i < limit; i += workers {
				if l := h.base[i]; l != nil {
					l.Touch(now)
				}
			}
			for i := shard; i < len(extras); i += workers {
				if l := extras[i]; l != nil {
					l.Touch(now)
				}
			}
		}
	}
}

// ExcludeTail stops heartbeating the last n base leases. The scenario uses it
// to make the long-silence group genuinely silent.
func (h *heartbeatDriver) ExcludeTail(n int) {
	limit := len(h.base) - n
	if limit < 0 {
		limit = 0
	}
	h.baseLimit.Store(int64(limit))
}

// AddBatch appends replacement/refill leases in a single copy-on-append step
// so adding thousands of leases is O(n) total rather than O(n^2).
func (h *heartbeatDriver) AddBatch(ls []*lease.Lease) {
	h.extrasMu.Lock()
	next := make([]*lease.Lease, 0, len(h.extras)+len(ls))
	next = append(next, h.extras...)
	next = append(next, ls...)
	h.extras = next
	h.extrasMu.Unlock()
}

func (h *heartbeatDriver) Stop() {
	h.once.Do(func() { close(h.stop) })
	h.wg.Wait()
}
