package cache

import "time"

// Get returns a copy of the value and touches LRU order.
func (c *Cache) Get(key string) ([]byte, bool) {
	sh := c.shardFor(key)
	sh.mu.Lock()
	e, ok := sh.items[key]
	if !ok {
		sh.mu.Unlock()
		return nil, false
	}
	e.lastAccess.Store(time.Now().UnixNano())
	sh.unlink(e)
	sh.pushFront(e)
	v := make([]byte, len(e.value))
	copy(v, e.value)
	sh.mu.Unlock()
	return v, true
}

// Put stores a defensive copy of value, touching LRU order.
func (c *Cache) Put(key string, value []byte) (evicted bool) {
	sh := c.shardFor(key)
	v := make([]byte, len(value))
	copy(v, value)

	sh.mu.Lock()
	now := time.Now().UnixNano()
	if e, ok := sh.items[key]; ok {
		sh.liveBytes += int64(len(v)) - int64(len(e.value))
		e.value = v
		e.lastAccess.Store(now)
		sh.unlink(e)
		sh.pushFront(e)
		sh.mu.Unlock()
		return false
	}

	e := &Entry{key: key, value: v}
	e.lastAccess.Store(now)
	sh.items[key] = e
	sh.pushFront(e)
	sh.count++
	sh.liveBytes += entrySize(e)

	// Hard cap: shed LRU tail so memory stays bounded even with convergence off.
	for sh.count > int64(sh.maxEntries) {
		victim := sh.tail
		sh.unlink(victim)
		delete(sh.items, victim.key)
		sh.count--
		sh.liveBytes -= entrySize(victim)
		evicted = true
	}
	sh.mu.Unlock()
	return evicted
}

func (c *Cache) Delete(key string) bool {
	sh := c.shardFor(key)
	sh.mu.Lock()
	e, ok := sh.items[key]
	if !ok {
		sh.mu.Unlock()
		return false
	}
	sh.unlink(e)
	delete(sh.items, e.key)
	sh.count--
	sh.liveBytes -= entrySize(e)
	sh.mu.Unlock()
	return true
}

func entrySize(e *Entry) int64 {
	// Approximate retained heap per entry: string header + key bytes +
	// slice header + value bytes + the Entry struct itself.
	return int64(len(e.key) + len(e.value) + 96)
}

// SweepResult reports what one shard sweep reclaimed.
type SweepResult struct {
	Removed    int64
	BytesFreed int64
	Compacted  bool
}

// SweepShard removes entries from the LRU tail whose last access is older
// than retainFor. When the reclaimed fraction crosses a threshold the map is
// rebuilt so its backing array actually shrinks (Go maps do not shrink alone).
func (c *Cache) SweepShard(idx int, retainFor time.Duration, compactFraction float64) SweepResult {
	sh := c.shards[idx]
	cutoff := time.Now().Add(-retainFor).UnixNano()

	sh.mu.Lock()
	before := sh.count
	var freed int64
	for sh.tail != nil && sh.tail.lastAccess.Load() < cutoff {
		victim := sh.tail
		sh.unlink(victim)
		delete(sh.items, victim.key)
		sh.count--
		freed += entrySize(victim)
	}
	sh.liveBytes -= freed

	res := SweepResult{Removed: before - sh.count, BytesFreed: freed}
	shouldCompact := before > 0 && float64(res.Removed)/float64(before) >= compactFraction
	if shouldCompact {
		rebuilt := make(map[string]*Entry, len(sh.items)*2)
		for k, v := range sh.items {
			rebuilt[k] = v
		}
		sh.items = rebuilt
		res.Compacted = true
	}
	sh.mu.Unlock()
	return res
}
