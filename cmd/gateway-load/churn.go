package main

import (
	"context"
	"fmt"
	"net"
	"time"

	"github.com/lsafjasf/20261210/internal/lease"
)

type churnConfig struct {
	addr          string
	n             int
	workers       int
	warmup        time.Duration
	settle        time.Duration
	pingInterval  time.Duration
	halfFrac      float64
	reconnectFrac float64
	idleFrac      float64
	loopbackPool  int
}

type reconnectPair struct {
	old   *clientConn
	fresh *clientConn
}

func runChurnMode(ctx context.Context, cfg churnConfig) error {
	nP := int(float64(cfg.n) * cfg.halfFrac)
	nR := int(float64(cfg.n) * cfg.reconnectFrac)
	nI := int(float64(cfg.n) * cfg.idleFrac)
	nH := cfg.n - nP - nR - nI
	if nH < 0 {
		nH = 0
	}

	rec := lease.NewSampleRecorder(cfg.n)
	conns, failures := connectWave(ctx, cfg.addr, "churn", cfg.n, cfg.workers, cfg.loopbackPool, rec)
	ok := int64(cfg.n) - failures
	fmt.Printf("[churn] n=%d partition healthy=%d half=%d reconnect=%d idle=%d | connect ok=%d fail=%d success=%.4f%%\n",
		cfg.n, nH, nP, nR, nI, ok, failures, float64(ok)/float64(cfg.n)*100)
	printLatency(rec)

	hSet := nonNil(conns[0:nH])
	pSet := nonNil(conns[nH : nH+nP])
	rSet := nonNil(conns[nH+nP : nH+nP+nR])
	iSet := nonNil(conns[nH+nP+nR:])

	ping := &pingSet{}
	for _, c := range append(append(append([]*clientConn{}, hSet...), pSet...), rSet...) {
		c.pingEnabled.Store(true)
	}
	ping.add(hSet...)
	ping.add(pSet...)
	ping.add(rSet...)
	pingStop := make(chan struct{})
	go ping.run(cfg.pingInterval, pingStop)
	time.Sleep(cfg.warmup)

	// Phase A: client half-close (FIN on the write side).
	halfAt := time.Now()
	for _, c := range pSet {
		c.pingEnabled.Store(false)
		if tc, ok := c.conn.(*net.TCPConn); ok {
			_ = tc.CloseWrite()
		} else {
			c.close()
		}
	}

	// Phase B: duplicate reconnect with the same client id.
	var pairs []reconnectPair
	for _, old := range rSet {
		old.pingEnabled.Store(false)
		fresh := dialHello(dialAddress(cfg.addr, old.index+1_000_000, cfg.loopbackPool), old.clientID, old.index+1_000_000)
		if fresh.connectErr == nil {
			pairs = append(pairs, reconnectPair{old: old, fresh: fresh})
			fresh.pingEnabled.Store(true)
			ping.add(fresh)
		}
	}
	reconnectAt := time.Now()

	// Phase C: idle group stays completely silent; wait for reclamation.
	deadline := time.Now().Add(cfg.settle)
	for time.Now().Before(deadline) {
		if observationsComplete(pSet, rSet, iSet, pairs) {
			break
		}
		select {
		case <-ctx.Done():
		case <-time.After(100 * time.Millisecond):
		}
	}
	close(pingStop)
	time.Sleep(200 * time.Millisecond)

	pEOF := countClosedAfter(pSet, halfAt)
	rOldEOF := 0
	rNewAlive := 0
	for _, p := range pairs {
		if p.old.closed() {
			rOldEOF++
		}
		if p.fresh.connectErr == nil && !p.fresh.closed() {
			rNewAlive++
		}
	}
	iEOF := countClosedAfter(iSet, halfAt)
	hAlive := 0
	hPongs := int64(0)
	for _, c := range hSet {
		if !c.closed() {
			hAlive++
		}
		hPongs += c.pongs.Load()
	}

	fmt.Printf("[churn] half-close: observedServerEOF=%d/%d\n", pEOF, len(pSet))
	fmt.Printf("[churn] reconnect: oldConnEOF=%d/%d replacementAlive=%d/%d (actionWall=%s)\n",
		rOldEOF, len(rSet), rNewAlive, len(pairs), reconnectAt.Sub(halfAt))
	fmt.Printf("[churn] idle: observedServerEOF=%d/%d\n", iEOF, len(iSet))
	fmt.Printf("[churn] healthy: alive=%d/%d totalPongs=%d\n", hAlive, len(hSet), hPongs)

	closeAll(conns)
	for _, p := range pairs {
		p.fresh.close()
	}

	if failures > 0 {
		return fmt.Errorf("%d connect failures", failures)
	}
	if hAlive != len(hSet) {
		return fmt.Errorf("%d healthy clients were affected", len(hSet)-hAlive)
	}
	return nil
}

func nonNil(cs []*clientConn) []*clientConn {
	out := make([]*clientConn, 0, len(cs))
	for _, c := range cs {
		if c != nil && c.connectErr == nil {
			out = append(out, c)
		}
	}
	return out
}

func countClosedAfter(cs []*clientConn, after time.Time) int {
	n := 0
	for _, c := range cs {
		if c.closed() && !c.closedAt().Before(after.Add(-time.Millisecond)) {
			n++
		}
	}
	return n
}

func observationsComplete(pSet, rSet, iSet []*clientConn, pairs []reconnectPair) bool {
	for _, c := range pSet {
		if !c.closed() {
			return false
		}
	}
	for _, c := range iSet {
		if !c.closed() {
			return false
		}
	}
	for _, p := range pairs {
		if !p.old.closed() || p.fresh.closed() {
			return false
		}
	}
	return true
}
