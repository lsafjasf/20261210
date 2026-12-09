package main

import (
	"bufio"
	"fmt"
	"net"
	"sync/atomic"
	"time"
)

// clientConn is one load-generator connection with a background reader that
// observes server-initiated closes (half-close reclaim, replacement, idle).
type clientConn struct {
	index    int
	clientID string
	conn     net.Conn
	reader   *bufio.Reader

	leaseID uint64
	fence   uint64

	connectLatency time.Duration
	connectErr     error

	eofAtNano atomic.Int64
	pongs     atomic.Int64
	// pingEnabled gates the background ping loop; scenario phases disable a
	// group right before its half-close/reconnect action so the idle path does
	// not preempt the intended scenario transition.
	pingEnabled atomic.Bool
}

func dialHello(addr, clientID string, index int) *clientConn {
	c := &clientConn{index: index, clientID: clientID}
	start := time.Now()
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		c.connectErr = err
		c.connectLatency = time.Since(start)
		return c
	}
	c.conn = conn
	c.reader = bufio.NewReaderSize(conn, 4096)
	_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if _, err := fmt.Fprintf(conn, "HELLO %s\n", clientID); err != nil {
		c.connectErr = err
		_ = conn.Close()
		c.connectLatency = time.Since(start)
		return c
	}
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	line, err := c.reader.ReadString('\n')
	c.connectLatency = time.Since(start)
	if err != nil {
		c.connectErr = err
		_ = conn.Close()
		return c
	}
	var id, fence uint64
	if _, err := fmt.Sscanf(line, "OK %d %d", &id, &fence); err != nil {
		c.connectErr = fmt.Errorf("bad hello response %q", stringsTrim(line))
		_ = conn.Close()
		return c
	}
	c.leaseID, c.fence = id, fence
	_ = conn.SetReadDeadline(time.Time{})
	go c.readLoop()
	return c
}

func stringsTrim(s string) string {
	for len(s) > 0 && (s[len(s)-1] == '\n' || s[len(s)-1] == '\r') {
		s = s[:len(s)-1]
	}
	return s
}

func (c *clientConn) readLoop() {
	for {
		line, err := c.reader.ReadString('\n')
		if err != nil {
			c.eofAtNano.Store(time.Now().UnixNano())
			return
		}
		if stringsTrim(line) == "PONG" {
			c.pongs.Add(1)
		}
	}
}

func (c *clientConn) closed() bool { return c.eofAtNano.Load() != 0 }

func (c *clientConn) closedAt() time.Time {
	v := c.eofAtNano.Load()
	if v == 0 {
		return time.Time{}
	}
	return time.Unix(0, v)
}

func (c *clientConn) ping() error {
	_ = c.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	_, err := fmt.Fprint(c.conn, "PING\n")
	return err
}

func (c *clientConn) close() {
	if c.conn != nil {
		_ = c.conn.Close()
	}
}
