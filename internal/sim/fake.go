// Package sim provides a deterministic 100k-concurrency workload that drives
// the lease manager through half-close, duplicate reconnect and long-silence
// scenarios, then audits every lifecycle event against ground truth.
package sim

import (
	"sync/atomic"
)

// FakeConn is an in-memory Transport that records Close calls. It models a
// TCP connection without socket overhead so 100k leases can be exercised in
// seconds.
type FakeConn struct {
	id     int64
	closed atomic.Bool
	closes atomic.Int32
}

// NewFakeConn creates a fake connection.
func NewFakeConn(id int64) *FakeConn { return &FakeConn{id: id} }

// Close marks the connection closed and counts the call.
func (c *FakeConn) Close() error {
	c.closes.Add(1)
	c.closed.Store(true)
	return nil
}

// Closed reports whether Close was called.
func (c *FakeConn) Closed() bool { return c.closed.Load() }

// CloseCount returns how many times Close was invoked.
func (c *FakeConn) CloseCount() int32 { return c.closes.Load() }

// ID returns the fake connection id.
func (c *FakeConn) ID() int64 { return c.id }
