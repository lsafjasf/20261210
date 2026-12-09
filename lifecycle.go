package volreplace

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"
)

func (m *Migrator) Cutover(ctx context.Context) error {
	started := time.Now()
	cutCtx, cancel := context.WithTimeout(ctx, m.cfg.CutoverTimeout)
	defer cancel()

	unlock, err := m.lockGate(cutCtx)
	if err != nil {
		return fmt.Errorf("wait for cutover: %w", err)
	}
	defer unlock()

	if m.loadState() != StateMigrating {
		return fmt.Errorf("%w: current state is %s", ErrNotMigrating, m.State())
	}
	if !m.snapshot().Ready() {
		return ErrNotReady
	}
	if err := m.target.Sync(cutCtx); err != nil {
		return fmt.Errorf("sync target before cutover: %w", err)
	}
	elapsed := time.Since(started)
	if elapsed > m.cfg.CutoverTimeout {
		return fmt.Errorf("%w: cutover took %s", context.DeadlineExceeded, elapsed)
	}

	now := time.Now()
	m.storeState(StateSwitched)
	m.mu.Lock()
	m.switchedAt = now
	m.retainedUntil = now.Add(m.cfg.Retention)
	m.cutoverDuration = elapsed
	m.mu.Unlock()

	if m.cfg.AutoCleanup {
		m.cleanupTimer = time.AfterFunc(m.cfg.Retention, func() {
			_ = m.Cleanup(context.Background())
		})
	}
	return nil
}

func (m *Migrator) lockGate(ctx context.Context) (func(), error) {
	const (
		waiting int32 = iota
		acquired
		abandoned
	)
	var status atomic.Int32
	owned := make(chan struct{})
	go func() {
		m.gate.Lock()
		if status.CompareAndSwap(waiting, acquired) {
			close(owned)
			return
		}
		m.gate.Unlock()
	}()

	select {
	case <-owned:
		return m.gate.Unlock, nil
	case <-ctx.Done():
		if status.CompareAndSwap(waiting, abandoned) {
			return nil, ctx.Err()
		}
		<-owned
		m.gate.Unlock()
		return nil, ctx.Err()
	}
}

// CleanupOldVolume closes the retained source volume after the retention
// window. Application reads and writes already route only to the target.
func (m *Migrator) Cleanup(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	state := m.loadState()
	if state != StateSwitched {
		if state == StateRetired {
			return nil
		}
		return fmt.Errorf("%w: current state is %s", ErrNotMigrating, state)
	}

	m.mu.Lock()
	if time.Now().Before(m.retainedUntil) {
		until := m.retainedUntil
		m.mu.Unlock()
		return fmt.Errorf("%w: retained until %s", ErrRetentionActive, until.Format(time.RFC3339Nano))
	}
	if m.sourceClosed {
		m.mu.Unlock()
		return nil
	}
	m.sourceClosed = true
	m.mu.Unlock()

	if err := m.source.Close(); err != nil {
		m.mu.Lock()
		m.lastErr = fmt.Errorf("close old volume: %w", err)
		m.mu.Unlock()
		return err
	}
	m.storeState(StateRetired)
	return nil
}

func (m *Migrator) Close() error {
	m.startMu.Lock()
	if m.copyStop != nil {
		m.copyStop()
	}
	m.startMu.Unlock()

	m.gate.Lock()
	state := m.loadState()
	if state == StateClosed {
		m.gate.Unlock()
		return nil
	}
	wasRetired := state == StateRetired
	m.storeState(StateClosed)
	m.mu.Lock()
	if m.cleanupTimer != nil {
		m.cleanupTimer.Stop()
	}
	alreadyClosed := m.sourceClosed
	m.sourceClosed = true
	m.mu.Unlock()
	m.gate.Unlock()

	m.copyWG.Wait()

	var firstErr error
	if !alreadyClosed && !wasRetired {
		if err := m.source.Close(); err != nil {
			firstErr = err
		}
	}
	if err := m.target.Close(); err != nil && firstErr == nil {
		firstErr = err
	}
	return firstErr
}
