// Package gateway wires the lease manager to a real TCP listener.
//
// Wire protocol (line oriented, UTF-8, '\n' terminated):
//
//	client -> server: HELLO <client-id>\n   (first line, within HelloTimeout)
//	server -> client: OK <lease-id> <fence>\n
//	client -> server: PING\n
//	server -> client: PONG\n
//
// Every successful read refreshes lease activity. A read EOF after the peer
// sent FIN is treated as a client half-close; a read deadline expiry is the
// transport-level idle signal; other read errors reclaim as closed. The
// manager's periodic sweep remains as a backstop for leases whose transport
// events are missed.
package gateway

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/lsafjasf/20261210/internal/lease"
)

// Config configures the TCP gateway.
type Config struct {
	// Addr is the listen address; ":0" picks an ephemeral port (tests).
	Addr string
	// Manager is the lease manager.
	Manager *lease.Manager
	// HelloTimeout bounds waiting for the HELLO line.
	HelloTimeout time.Duration
	// ConnectRecorder, if set, receives server-side accept-to-OK latencies.
	ConnectRecorder *lease.SampleRecorder
}

func (c *Config) withDefaults() {
	if c.Addr == "" {
		c.Addr = ":0"
	}
	if c.HelloTimeout <= 0 {
		c.HelloTimeout = 5 * time.Second
	}
}

// Server is the TCP gateway.
type Server struct {
	cfg Config
	m   *lease.Manager
	ln  net.Listener

	wg        sync.WaitGroup
	closeOnce sync.Once
}

// NewServer listens on cfg.Addr.
func NewServer(cfg Config) (*Server, error) {
	cfg.withDefaults()
	if cfg.Manager == nil {
		return nil, errors.New("gateway: Manager is required")
	}
	ln, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		return nil, err
	}
	return &Server{cfg: cfg, m: cfg.Manager, ln: ln}, nil
}

// Addr returns the actual listen address (useful with :0).
func (s *Server) Addr() net.Addr { return s.ln.Addr() }

// Serve accepts connections until ctx is canceled or Shutdown closes the
// listener. It also starts the manager's online sweep.
func (s *Server) Serve(ctx context.Context) error {
	s.m.Start(ctx)
	stopAccept := context.AfterFunc(ctx, func() { _ = s.ln.Close() })
	defer stopAccept()

	for {
		conn, err := s.ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) || ctx.Err() != nil {
				return nil
			}
			return err
		}
		s.wg.Add(1)
		go s.handleConn(ctx, conn)
	}
}

// Shutdown stops accepting, drains all leases (which closes every connection
// through the manager), and waits for session goroutines to exit.
func (s *Server) Shutdown(ctx context.Context) error {
	s.closeOnce.Do(func() { _ = s.ln.Close() })
	if err := s.m.Close(ctx); err != nil {
		return err
	}
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Server) handleConn(ctx context.Context, conn net.Conn) {
	defer s.wg.Done()
	defer conn.Close()

	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetKeepAlive(true)
		_ = tc.SetKeepAlivePeriod(30 * time.Second)
	}

	acceptedAt := time.Now()
	reader := bufio.NewReaderSize(conn, 4096)

	_ = conn.SetReadDeadline(time.Now().Add(s.cfg.HelloTimeout))
	line, err := reader.ReadString('\n')
	if err != nil {
		return
	}
	clientID := strings.TrimSpace(strings.TrimPrefix(line, "HELLO"))
	clientID = strings.TrimSpace(clientID)
	if clientID == "" || len(clientID) > 256 || strings.ContainsAny(clientID, " \t\r\n") {
		_, _ = conn.Write([]byte("ERR invalid-client-id\n"))
		return
	}

	l, err := s.m.Acquire(ctx, clientID, conn)
	if err != nil {
		_, _ = fmt.Fprintf(conn, "ERR %s\n", err.Error())
		return
	}
	if s.cfg.ConnectRecorder != nil {
		s.cfg.ConnectRecorder.Record(time.Since(acceptedAt))
	}
	if _, err := fmt.Fprintf(conn, "OK %d %d\n", l.ID(), l.Fence()); err != nil {
		// Write failed; reclaim immediately via the session exit path below.
		_ = s.m.Reclaim(l.ID(), l.Fence(), lease.ReasonClosed)
		return
	}

	idleTimeout := s.m.Config().IdleTimeout
	for {
		_ = conn.SetReadDeadline(time.Now().Add(idleTimeout))
		line, err := reader.ReadString('\n')
		if err != nil {
			s.reclaimOnReadError(l, err)
			return
		}
		l.Touch(s.m.Now())
		switch strings.TrimSpace(line) {
		case "PING":
			_, _ = conn.Write([]byte("PONG\n"))
		default:
			// Any application bytes count as activity; the protocol only
			// requires PING as an explicit keepalive.
		}
	}
}

func (s *Server) reclaimOnReadError(l *lease.Lease, err error) {
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		_ = s.m.Reclaim(l.ID(), l.Fence(), lease.ReasonIdle)
		return
	}
	if errors.Is(err, io.EOF) {
		_ = s.m.HandleHalfClose(l.ID(), l.Fence())
		return
	}
	_ = s.m.Reclaim(l.ID(), l.Fence(), lease.ReasonClosed)
}
