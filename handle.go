package rangeconverge

import "sync"

// Handle serializes process-local restart switching. Callers that capture an
// Engine directly may observe ErrClosed while a restart closes the old
// generation; the acceptance harness retries those scans.
type Handle struct {
	mu     sync.RWMutex
	dir    string
	engine *Engine
}

func OpenHandle(dir string) (*Handle, error) {
	engine, err := Open(dir)
	if err != nil {
		return nil, err
	}
	return &Handle{dir: dir, engine: engine}, nil
}

func (handle *Handle) Dir() string { return handle.dir }

func (handle *Handle) Engine() *Engine {
	handle.mu.RLock()
	defer handle.mu.RUnlock()
	return handle.engine
}

func (handle *Handle) PutMany(puts []Put) error {
	handle.mu.RLock()
	engine := handle.engine
	handle.mu.RUnlock()
	if engine == nil {
		return ErrClosed
	}
	return engine.PutMany(puts)
}

func (handle *Handle) Put(key, value []byte) error {
	return handle.PutMany([]Put{{Key: key, Value: value}})
}

func (handle *Handle) DeleteRange(start, end []byte) (Boundary, error) {
	handle.mu.RLock()
	engine := handle.engine
	handle.mu.RUnlock()
	if engine == nil {
		return Boundary{}, ErrClosed
	}
	return engine.DeleteRange(start, end)
}

func (handle *Handle) Delete(key []byte) error {
	handle.mu.RLock()
	engine := handle.engine
	handle.mu.RUnlock()
	if engine == nil {
		return ErrClosed
	}
	return engine.Delete(key)
}

func (handle *Handle) Compact() (CompactionReport, error) {
	handle.mu.RLock()
	engine := handle.engine
	handle.mu.RUnlock()
	if engine == nil {
		return CompactionReport{}, ErrClosed
	}
	return engine.Compact()
}

// Restart closes the current generation and reopens the same durable directory.
func (handle *Handle) Restart() error {
	handle.mu.Lock()
	defer handle.mu.Unlock()
	old := handle.engine
	handle.engine = nil
	if old != nil {
		if err := old.Close(); err != nil {
			return err
		}
	}
	engine, err := Open(handle.dir)
	if err != nil {
		return err
	}
	handle.engine = engine
	return nil
}

func (handle *Handle) Close() error {
	handle.mu.Lock()
	engine := handle.engine
	handle.engine = nil
	handle.mu.Unlock()
	if engine != nil {
		return engine.Close()
	}
	return nil
}
