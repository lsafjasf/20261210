// Command gateway-server runs the TCP gateway with the lease online
// reclamation manager.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/lsafjasf/20261210/internal/gateway"
	"github.com/lsafjasf/20261210/internal/lease"
)

func main() {
	addr := flag.String("addr", ":9100", "listen address")
	maxLeases := flag.Int("max-leases", 100_000, "maximum concurrent leases")
	idleTimeout := flag.Duration("idle-timeout", 3*time.Second, "idle lease timeout")
	sweepInterval := flag.Duration("sweep-interval", 200*time.Millisecond, "idle sweep interval")
	reclaimSLA := flag.Duration("reclaim-sla", 10*time.Second, "reclamation SLA")
	admissionTimeout := flag.Duration("admission-timeout", 200*time.Millisecond, "capacity admission wait")
	burstRate := flag.Float64("burst-rate", 0, "burst replenishment rate leases/s (0 disables)")
	burstBurst := flag.Float64("burst-burst", 0, "burst bucket size (0 = rate)")
	helloTimeout := flag.Duration("hello-timeout", 5*time.Second, "HELLO line timeout")
	statsInterval := flag.Duration("stats-interval", 5*time.Second, "stats log interval (0 disables)")
	flag.Parse()

	cfg := lease.Config{
		MaxLeases:        *maxLeases,
		IdleTimeout:      *idleTimeout,
		SweepInterval:    *sweepInterval,
		ReclaimSLA:       *reclaimSLA,
		AdmissionTimeout: *admissionTimeout,
		BurstRate:        *burstRate,
		BurstCapacity:    *burstBurst,
		Mode:             lease.ModeOnline,
		Clock:            lease.RealClock{},
		Metrics:          lease.NewMetrics(),
	}
	m := lease.NewManager(cfg)
	connectRec := lease.NewSampleRecorder(100_000)
	srv, err := gateway.NewServer(gateway.Config{
		Addr:            *addr,
		Manager:         m,
		HelloTimeout:    *helloTimeout,
		ConnectRecorder: connectRec,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "listen: %v\n", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if *statsInterval > 0 {
		go logStats(ctx, m, *statsInterval)
	}
	fmt.Fprintf(os.Stderr, "gateway listening on %s (maxLeases=%d idle=%s sweep=%s burst=%.0f/s)\n",
		srv.Addr(), *maxLeases, *idleTimeout, *sweepInterval, *burstRate)

	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ctx) }()

	select {
	case err := <-serveErr:
		if err != nil {
			fmt.Fprintf(os.Stderr, "serve: %v\n", err)
		}
	case <-ctx.Done():
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		fmt.Fprintf(os.Stderr, "shutdown: %v\n", err)
		os.Exit(1)
	}
	snap := m.Metrics().AcquireLatency.Percentiles()
	fmt.Fprintf(os.Stderr, "shutdown complete: acquired=%d success=%d rejected=%d reclaimed=%d fenceRejected=%d\n",
		m.Metrics().AcquireTotal.Load(), m.Metrics().AcquireSuccess.Load(), m.Metrics().AcquireRejected.Load(),
		m.Metrics().ReclaimTotal.Load(), m.Metrics().FenceRejected.Load())
	fmt.Fprintf(os.Stderr, "acquire latency p50=%s p99=%s p999=%s max=%s\n",
		snap.P50, snap.P99, snap.P999, snap.Max)
	cs := connectRec.Percentiles()
	fmt.Fprintf(os.Stderr, "tcp connect (accept->OK) count=%d p50=%s p99=%s p999=%s max=%s\n",
		cs.Count, cs.P50, cs.P99, cs.P999, cs.Max)
}

func logStats(ctx context.Context, m *lease.Manager, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			metrics := m.Metrics()
			p := metrics.AcquireLatency.Percentiles()
			r := metrics.ReclaimLatency.Percentiles()
			fmt.Fprintf(os.Stderr,
				"[stats] slots=%d/%d leases=%d clients=%d acquired=%d ok=%d reject=%d reclaimed=%d (half=%d repl=%d idle=%d closed=%d shutdown=%d) fenceDrop=%d slaExceed=%d acqP99=%s reclaimP99=%s reclaimMax=%s\n",
				m.SlotUsage(), m.Capacity(), m.LeaseCount(), m.ClientCount(),
				metrics.AcquireTotal.Load(), metrics.AcquireSuccess.Load(), metrics.AcquireRejected.Load(),
				metrics.ReclaimTotal.Load(),
				metrics.ReclaimCountFor(lease.ReasonHalfClose),
				metrics.ReclaimCountFor(lease.ReasonReplaced),
				metrics.ReclaimCountFor(lease.ReasonIdle),
				metrics.ReclaimCountFor(lease.ReasonClosed),
				metrics.ReclaimCountFor(lease.ReasonShutdown),
				metrics.FenceRejected.Load(), metrics.ReclaimSLAExceed.Load(),
				p.P99, r.P99, r.Max)
		}
	}
}
