package volreplace

import (
	"context"
	"fmt"
	"sync"
)

func (m *Migrator) Read(ctx context.Context, off int64, p []byte) (int, error) {
	m.gate.RLock()
	defer m.gate.RUnlock()

	state := m.loadState()
	if state == StateClosed {
		return 0, ErrClosed
	}
	if len(p) == 0 {
		return 0, nil
	}
	first, last, err := m.blockRange(off, len(p))
	if err != nil {
		return 0, err
	}

	progressive := state == StateMigrating && m.cfg.Mode == ModeProgressive
	unlock := m.lockBlocks(first, last, progressive)
	defer unlock()

	var volume Volume
	switch {
	case state == StateIdle, state == StateFailed:
		volume = m.source
	case state == StateMigrating && m.cfg.Mode == ModeParallel:
		volume = m.source
	case state == StateMigrating:
		for i := first; i <= last; i++ {
			if err := m.copyBlockLocked(ctx, i); err != nil {
				return 0, err
			}
		}
		volume = m.target
	case state == StateSwitched, state == StateRetired:
		volume = m.target
	default:
		return 0, fmt.Errorf("%w: cannot read in state %s", ErrMigrationFailed, state)
	}

	n, err := volume.Read(ctx, off, p)
	if err == nil && n != len(p) {
		err = exactTransfer(n, len(p), nil)
	}
	if err == nil {
		m.readCount.Add(1)
	}
	return n, err
}

func (m *Migrator) Write(ctx context.Context, off int64, p []byte) (int, error) {
	m.gate.RLock()
	defer m.gate.RUnlock()

	state := m.loadState()
	if state == StateClosed {
		return 0, ErrClosed
	}
	if len(p) == 0 {
		return 0, nil
	}
	first, last, err := m.blockRange(off, len(p))
	if err != nil {
		return 0, err
	}
	unlock := m.lockBlocks(first, last, true)
	defer unlock()

	switch state {
	case StateIdle:
		return m.writeSingle(ctx, m.source, p, off)
	case StateMigrating, StateFailed:
		return m.writeDual(ctx, off, p)
	case StateSwitched, StateRetired:
		return m.writeSingle(ctx, m.target, p, off)
	default:
		return 0, fmt.Errorf("%w: cannot write in state %s", ErrMigrationFailed, state)
	}
}

func (m *Migrator) writeSingle(ctx context.Context, volume Volume, p []byte, off int64) (int, error) {
	n, err := volume.Write(ctx, off, p)
	if err == nil && n != len(p) {
		err = exactTransfer(n, len(p), nil)
	}
	if err != nil {
		return n, err
	}
	m.writeCount.Add(1)
	return n, nil
}

func (m *Migrator) writeDual(ctx context.Context, off int64, p []byte) (int, error) {
	var (
		sourceN, targetN int
		sourceErr        error
		targetErr        error
		wg               sync.WaitGroup
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		sourceN, sourceErr = m.source.Write(ctx, off, p)
		if sourceErr == nil && sourceN != len(p) {
			sourceErr = exactTransfer(sourceN, len(p), nil)
		}
	}()
	go func() {
		defer wg.Done()
		targetN, targetErr = m.target.Write(ctx, off, p)
		if targetErr == nil && targetN != len(p) {
			targetErr = exactTransfer(targetN, len(p), nil)
		}
	}()
	wg.Wait()

	if sourceErr != nil {
		m.fail(fmt.Errorf("source write: %w", sourceErr))
		return sourceN, sourceErr
	}
	if targetErr != nil {
		m.fail(fmt.Errorf("target write: %w", targetErr))
		return targetN, targetErr
	}
	m.writeCount.Add(1)
	m.dualWriteCount.Add(1)
	return len(p), nil
}
