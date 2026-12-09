// Command gateway-load is a real-TCP load generator for the gateway.
//
//	-mode=wave : N concurrent clients connect, stay healthy with PINGs, and
//	             report connect success/latency and unexpected closes.
//	-mode=churn: partitions clients into healthy / half-close / reconnect /
//	             silent-idle groups and observes server-side reclamation over
//	             real sockets.
package main

import (
	"context"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/lsafjasf/20261210/internal/lease"
)

type pingSet struct {
	mu    sync.RWMutex
	conns []*clientConn
}

func (p *pingSet) add(cs ...*clientConn) {
	p.mu.Lock()
	p.conns = append(p.conns, cs...)
	p.mu.Unlock()
}

func (p *pingSet) run(interval time.Duration, stop <-chan struct{}) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			p.mu.RLock()
			snapshot := append([]*clientConn(nil), p.conns...)
			p.mu.RUnlock()
			for _, c := range snapshot {
				if c != nil && c.connectErr == nil && !c.closed() && c.pingEnabled.Load() {
					_ = c.ping()
				}
			}
		}
	}
}

// dialAddress spreads connections across the loopback /8 pool when requested,
// giving each destination its own ephemeral port space.
func dialAddress(addr string, index, pool int) string {
	if pool <= 0 {
		return addr
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil || host != "127.0.0.1" {
		return addr
	}
	return fmt.Sprintf("127.0.0.%d:%s", (index%pool)+1, port)
}

// connectWave dials n clients with bounded workers and returns the conns and
// exact connect-latency samples.
func connectWave(ctx context.Context, addr, prefix string, n, workers, pool int, rec *lease.SampleRecorder) ([]*clientConn, int64) {
	conns := make([]*clientConn, n)
	var failures atomic.Int64
	jobs := make(chan int, workers*2)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				c := dialHello(dialAddress(addr, i, pool), fmt.Sprintf("%s-%d", prefix, i), i)
				rec.Record(c.connectLatency)
				conns[i] = c
				if c.connectErr != nil {
					failures.Add(1)
				}
			}
		}()
	}
	for i := 0; i < n; i++ {
		select {
		case jobs <- i:
		case <-ctx.Done():
		}
	}
	close(jobs)
	wg.Wait()
	return conns, failures.Load()
}

func printLatency(rec *lease.SampleRecorder) {
	s := rec.Percentiles()
	fmt.Printf("connect latency: count=%d min=%s p50=%s p99=%s p999=%s max=%s mean=%s\n",
		s.Count, s.Min, s.P50, s.P99, s.P999, s.Max, s.Mean)
}

func closeAll(conns []*clientConn) {
	for _, c := range conns {
		if c != nil {
			c.close()
		}
	}
}

func main() {
	addr := flag.String("addr", "127.0.0.1:9100", "gateway address")
	mode := flag.String("mode", "wave", "load mode: wave|churn")
	clients := flag.Int("clients", 1000, "number of clients")
	concurrency := flag.Int("concurrency", 1024, "dial/hello worker concurrency")
	hold := flag.Duration("hold", 10*time.Second, "wave hold duration with pings")
	pingInterval := flag.Duration("ping-interval", time.Second, "ping interval")
	warmup := flag.Duration("warmup", 1500*time.Millisecond, "churn warmup with pings")
	settle := flag.Duration("settle", 4*time.Second, "churn observation window")
	halfFrac := flag.Float64("half-frac", 0.1, "churn half-close fraction")
	reconnectFrac := flag.Float64("reconnect-frac", 0.1, "churn reconnect fraction")
	idleFrac := flag.Float64("idle-frac", 0.1, "churn silent-idle fraction")
	loopbackPool := flag.Int("loopback-pool", 0, "spread dials across N 127.0.0.x targets to widen ephemeral port space")
	timeout := flag.Duration("timeout", 180*time.Second, "overall timeout")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()

	var err error
	switch *mode {
	case "wave":
		err = runWaveMode(ctx, *addr, *clients, *concurrency, *hold, *pingInterval, *loopbackPool)
	case "churn":
		err = runChurnMode(ctx, churnConfig{
			addr: *addr, n: *clients, workers: *concurrency,
			warmup: *warmup, settle: *settle, pingInterval: *pingInterval,
			halfFrac: *halfFrac, reconnectFrac: *reconnectFrac, idleFrac: *idleFrac,
			loopbackPool: *loopbackPool,
		})
	default:
		err = fmt.Errorf("unknown mode %q", *mode)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "load generator failed: %v\n", err)
		os.Exit(1)
	}
}

func runWaveMode(ctx context.Context, addr string, n, workers int, hold, pingInterval time.Duration, pool int) error {
	rec := lease.NewSampleRecorder(n)
	start := time.Now()
	conns, failures := connectWave(ctx, addr, "wave", n, workers, pool, rec)
	waveWall := time.Since(start)
	ok := int64(n) - failures
	fmt.Printf("[wave] n=%d ok=%d fail=%d success=%.4f%% waveWall=%s\n",
		n, ok, failures, float64(ok)/float64(n)*100, waveWall)
	printLatency(rec)

	healthy := make([]*clientConn, 0, ok)
	var pongs int64
	for _, c := range conns {
		if c != nil && c.connectErr == nil {
			healthy = append(healthy, c)
			c.pingEnabled.Store(true)
		}
	}
	ping := &pingSet{}
	ping.add(healthy...)
	pingStop := make(chan struct{})
	go ping.run(pingInterval, pingStop)

	select {
	case <-time.After(hold):
	case <-ctx.Done():
		close(pingStop)
		closeAll(conns)
		return ctx.Err()
	}
	close(pingStop)
	time.Sleep(200 * time.Millisecond) // let final PONGs arrive

	closedUnexpected := 0
	for _, c := range healthy {
		pongs += c.pongs.Load()
		if c.closed() {
			closedUnexpected++
		}
	}
	fmt.Printf("[wave] hold=%s pings -> totalPongs=%d unexpectedServerCloses=%d\n",
		hold, pongs, closedUnexpected)
	closeAll(conns)

	if failures > 0 {
		return fmt.Errorf("%d/%d connect failures", failures, n)
	}
	if closedUnexpected > 0 {
		return fmt.Errorf("%d healthy connections closed during hold", closedUnexpected)
	}
	fmt.Println("[wave] PASS: all connections established and stayed healthy")
	return nil
}
