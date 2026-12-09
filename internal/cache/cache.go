// Package cache provides a sharded, bounded in-memory key/value store with
// per-shard LRU order and live working-set convergence support.
package cache

import (
	"sync"
	"sync/atomic"
	"time"
)

// Entry is one stored value with an intrusive doubly linked LRU node.
type Entry struct {
	key        string
	value      []byte
	lastAccess atomic.Int64 // unix nanoseconds; written while holding shard lock
	prev       *Entry
	next       *Entry
}

func (e *Entry) LastAccess() time.Time {
	return time.Unix(0, e.lastAccess.Load())
}

// Shard is one independently locked partition of the cache.
type Shard struct {
	mu        sync.Mutex
	items     map[string]*Entry
	head      *Entry // most recently used
	tail      *Entry // least recently used
	count     int64
	liveBytes int64

	maxEntries int
}

func newShard(maxEntries int) *Shard {
	return &Shard{
		items:      make(map[string]*Entry),
		maxEntries: maxEntries,
	}
}

func (s *Shard) unlink(e *Entry) {
	if e.prev != nil {
		e.prev.next = e.next
	} else {
		s.head = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		s.tail = e.prev
	}
	e.prev, e.next = nil, nil
}

func (s *Shard) pushFront(e *Entry) {
	e.prev = nil
	e.next = s.head
	if s.head != nil {
		s.head.prev = e
	}
	s.head = e
	if s.tail == nil {
		s.tail = e
	}
}

// Cache is the full store: N shards selected by key hash.
type Cache struct {
	shards     []*Shard
	shardCount uint64
	shardMask  uint64
}

// New creates a cache with the given number of shards (rounded down to a
// power of two) and a per-shard hard entry cap.
func New(shardCount, perShardMaxEntries int) *Cache {
	n := nextPow2(shardCount)
	c := &Cache{
		shards:     make([]*Shard, n),
		shardCount: uint64(n),
		shardMask:  uint64(n - 1),
	}
	for i := range c.shards {
		c.shards[i] = newShard(perShardMaxEntries)
	}
	return c
}

func nextPow2(n int) int {
	if n < 1 {
		return 1
	}
	p := 1
	for p < n {
		p <<= 1
	}
	return p
}

func (c *Cache) shardFor(key string) *Shard {
	return c.shards[fnv1a(key)&c.shardMask]
}

func fnv1a(s string) uint64 {
	h := uint64(14695981039346656037)
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= 1099511628211
	}
	return h
}

// SnapshotStats is a point-in-time aggregate view.
type SnapshotStats struct {
	Shards      int
	Entries     int64
	LiveBytes   int64
	PerShardCap int64
}

func (c *Cache) Snapshot() SnapshotStats {
	var st SnapshotStats
	st.Shards = len(c.shards)
	for _, sh := range c.shards {
		sh.mu.Lock()
		st.Entries += sh.count
		st.LiveBytes += sh.liveBytes
		sh.mu.Unlock()
	}
	st.PerShardCap = int64(c.shards[0].maxEntries)
	return st
}

func (c *Cache) ShardCount() int { return len(c.shards) }
