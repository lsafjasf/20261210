package volreplace

import (
	"context"
	"fmt"
	"io"
	"sync"
	"time"
)

func (m *Migrator) copyLoop(ctx context.Context) {
	defer m.copyWG.Done()
	for i := int64(0); i < m.totalBlocks; i++ {
		if err := m.copyBlock(ctx, i); err != nil {
			m.finishCopy(err)
			return
		}
	}
	m.finishCopy(nil)
}

func (m *Migrator) copyBlock(ctx context.Context, index int64) error {
	m.blockLocks[index].Lock()
	defer m.blockLocks[index].Unlock()
	return m.copyBlockLocked(ctx, index)
}

// copyBlockLocked copies one block while the caller holds its write lock.
func (m *Migrator) copyBlockLocked(ctx context.Context, index int64) error {
	if m.copied[index] {
		return nil
	}
	length := m.blockBytes(index)
	if err := m.limiter.wait(ctx, length); err != nil {
		m.fail(fmt.Errorf("pace copy block %d: %w", index, err))
		return err
	}
	buf := make([]byte, length)
	n, err := m.source.Read(ctx, index*m.blockSize, buf)
	if err == nil && int64(n) != length {
		err = io.ErrUnexpectedEOF
	}
	if err != nil {
		m.fail(fmt.Errorf("read source block %d: %w", index, err))
		return err
	}
	n, err = m.target.Write(ctx, index*m.blockSize, buf)
	if err == nil && int64(n) != length {
		err = io.ErrShortWrite
	}
	if err != nil {
		m.fail(fmt.Errorf("write target block %d: %w", index, err))
		return err
	}
	m.copied[index] = true
	m.copiedBlocks.Add(1)
	m.copiedBytes.Add(length)
	m.copyBytes.Add(length)
	return nil
}

func (m *Migrator) blockBytes(index int64) int64 {
	off := index * m.blockSize
	remaining := m.totalBytes - off
	if remaining < m.blockSize {
		return remaining
	}
	return m.blockSize
}

type bandwidthLimiter struct {
	rate int64
	mu   sync.Mutex
	next time.Time
}

func (l *bandwidthLimiter) wait(ctx context.Context, bytes int64) error {
	if l.rate <= 0 || bytes <= 0 {
		return ctx.Err()
	}
	delay := time.Duration(float64(bytes) / float64(l.rate) * float64(time.Second))
	l.mu.Lock()
	now := time.Now()
	start := now
	if l.next.After(now) {
		start = l.next
	}
	l.next = start.Add(delay)
	l.mu.Unlock()

	if !start.After(now) {
		return ctx.Err()
	}
	timer := time.NewTimer(start.Sub(now))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func exactTransfer(n int, want int, err error) error {
	if err != nil {
		return err
	}
	if n != want {
		return io.ErrShortWrite
	}
	return nil
}
