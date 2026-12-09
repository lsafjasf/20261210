package gateway

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/lsafjasf/20261210/internal/lease"
)

type testServer struct {
	srv    *Server
	m      *lease.Manager
	addr   string
	cancel context.CancelFunc
}

func startTestServer(t *testing.T, cfg lease.Config) *testServer {
	t.Helper()
	m := lease.NewManager(cfg)
	srv, err := NewServer(Config{
		Addr:         "127.0.0.1:0",
		Manager:      m,
		HelloTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("new server: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() { _ = srv.Serve(ctx) }()
	ts := &testServer{srv: srv, m: m, addr: srv.Addr().String(), cancel: cancel}
	t.Cleanup(func() {
		cancel()
		closeCtx, c := context.WithTimeout(context.Background(), 5*time.Second)
		defer c()
		_ = srv.Shutdown(closeCtx)
	})
	return ts
}

func dial(t *testing.T, addr string) net.Conn {
	t.Helper()
	c, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	return c
}

func sendLine(t *testing.T, c net.Conn, line string) {
	t.Helper()
	_ = c.SetWriteDeadline(time.Now().Add(2 * time.Second))
	if _, err := fmt.Fprintf(c, "%s\n", line); err != nil {
		t.Fatalf("write %q: %v", line, err)
	}
}

func readLine(t *testing.T, c net.Conn) string {
	t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(3 * time.Second))
	r := bufio.NewReader(c)
	line, err := r.ReadString('\n')
	if err != nil {
		t.Fatalf("read line: %v", err)
	}
	return strings.TrimSpace(line)
}

func hello(t *testing.T, c net.Conn, clientID string) (leaseID uint64, fence uint64) {
	t.Helper()
	sendLine(t, c, "HELLO "+clientID)
	resp := readLine(t, c)
	var id, f uint64
	if _, err := fmt.Sscanf(resp, "OK %d %d", &id, &f); err != nil {
		t.Fatalf("expected OK response, got %q: %v", resp, err)
	}
	return id, f
}

func waitFor(t *testing.T, timeout time.Duration, fn func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for: %s", msg)
}

func TestHelloPingPongAndLeaseIndex(t *testing.T) {
	ts := startTestServer(t, lease.Config{})
	c := dial(t, ts.addr)
	defer c.Close()
	id, fence := hello(t, c, "client-ping")
	if id == 0 || fence != 1 {
		t.Fatalf("unexpected lease id=%d fence=%d", id, fence)
	}
	sendLine(t, c, "PING")
	if got := readLine(t, c); got != "PONG" {
		t.Fatalf("expected PONG, got %q", got)
	}
	l, ok := ts.m.LeaseByClient("client-ping")
	if !ok || l.ID() != id || l.Fence() != fence || l.State() != lease.StateActive {
		t.Fatalf("lease index mismatch: ok=%v lease=%+v", ok, l)
	}
}

func TestHalfCloseTriggersReclaim(t *testing.T) {
	ts := startTestServer(t, lease.Config{IdleTimeout: time.Hour})
	c := dial(t, ts.addr)
	defer c.Close()
	id, _ := hello(t, c, "half-close-1")

	tc := c.(*net.TCPConn)
	if err := tc.CloseWrite(); err != nil {
		t.Fatalf("CloseWrite: %v", err)
	}
	waitFor(t, 2*time.Second, func() bool {
		return ts.m.Metrics().ReclaimCountFor(lease.ReasonHalfClose) == 1
	}, "half-close reclaim event")
	if _, ok := ts.m.Lease(id); ok {
		t.Fatalf("lease %d still indexed after half-close reclaim", id)
	}
	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := bufio.NewReader(c).ReadString('\n'); err == nil {
		t.Fatal("expected server to close the connection after reclaim")
	}
}

func TestDuplicateReconnectReplacesOldGeneration(t *testing.T) {
	ts := startTestServer(t, lease.Config{IdleTimeout: time.Hour})
	old := dial(t, ts.addr)
	defer old.Close()
	oldID, oldFence := hello(t, old, "dup-client")

	fresh := dial(t, ts.addr)
	defer fresh.Close()
	newID, newFence := hello(t, fresh, "dup-client")
	if newFence != oldFence+1 || newID == oldID {
		t.Fatalf("generation not incremented: old=(%d,%d) new=(%d,%d)", oldID, oldFence, newID, newFence)
	}
	waitFor(t, 2*time.Second, func() bool {
		l, ok := ts.m.LeaseByClient("dup-client")
		return ok && l.Fence() == newFence && l.ID() == newID
	}, "new generation becomes current")
	waitFor(t, 2*time.Second, func() bool {
		return ts.m.Metrics().ReclaimCountFor(lease.ReasonReplaced) == 1
	}, "replacement reclaim counted")

	// The old connection must be closed by the manager slot transfer cleanup.
	_ = old.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := bufio.NewReader(old).ReadString('\n'); err == nil {
		t.Fatal("old connection was not closed after replacement")
	}
	// The new healthy connection stays usable.
	sendLine(t, fresh, "PING")
	if got := readLine(t, fresh); got != "PONG" {
		t.Fatalf("replacement connection not healthy: %q", got)
	}
}

func TestIdleReadDeadlineReclaimsSilentClient(t *testing.T) {
	ts := startTestServer(t, lease.Config{
		IdleTimeout:   80 * time.Millisecond,
		SweepInterval: 20 * time.Millisecond,
	})
	c := dial(t, ts.addr)
	defer c.Close()
	id, _ := hello(t, c, "silent-client")

	waitFor(t, 2*time.Second, func() bool {
		return ts.m.Metrics().ReclaimCountFor(lease.ReasonIdle) == 1
	}, "idle reclaim event")
	if _, ok := ts.m.Lease(id); ok {
		t.Fatal("silent lease still indexed")
	}
	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := bufio.NewReader(c).ReadString('\n'); err == nil {
		t.Fatal("expected idle-reclaimed connection to close")
	}
}

func TestCapacityAdmissionAndReallocation(t *testing.T) {
	ts := startTestServer(t, lease.Config{
		MaxLeases:        2,
		IdleTimeout:      time.Hour,
		SweepInterval:    50 * time.Millisecond,
		AdmissionTimeout: 300 * time.Millisecond,
	})
	c1 := dial(t, ts.addr)
	defer c1.Close()
	hello(t, c1, "cap-1")
	c2 := dial(t, ts.addr)
	defer c2.Close()
	hello(t, c2, "cap-2")

	c3 := dial(t, ts.addr)
	defer c3.Close()
	sendLine(t, c3, "HELLO cap-3")
	resp := readLine(t, c3)
	if !strings.HasPrefix(resp, "ERR") {
		t.Fatalf("expected capacity rejection, got %q", resp)
	}

	// Releasing one slot via full close must make capacity available again.
	if err := c1.Close(); err != nil {
		t.Fatal(err)
	}
	c4 := dial(t, ts.addr)
	defer c4.Close()
	id, fence := hello(t, c4, "cap-4")
	if id == 0 || fence != 1 {
		t.Fatalf("reallocated slot did not admit client: id=%d fence=%d", id, fence)
	}
}

func TestInvalidHelloRejected(t *testing.T) {
	ts := startTestServer(t, lease.Config{})
	c := dial(t, ts.addr)
	defer c.Close()
	sendLine(t, c, "HELLO ")
	resp := readLine(t, c)
	if !strings.HasPrefix(resp, "ERR") {
		t.Fatalf("expected ERR for empty client id, got %q", resp)
	}
}
