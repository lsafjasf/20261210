package store

import (
	"sync"
	"sync/atomic"
	"time"
)

type entry struct {
	mu   sync.Mutex
	head atomic.Pointer[version]
}

type shard struct {
	mu    sync.RWMutex
	items map[string]*entry
}

type DB struct {
	config Config

	commitMu         sync.RWMutex
	compactMu        sync.Mutex
	compactScheduled atomic.Bool

	seq      atomic.Uint64
	shards   []*shard
	closed   atomic.Bool
	memBytes atomic.Uint64

	snapshotMu     sync.Mutex
	snapshots      map[string]*Snapshot
	nextSnapshotID uint64

	keys              atomic.Int64
	versions          atomic.Int64
	snapshotsCreated  atomic.Uint64
	snapshotsExpired  atomic.Uint64
	compactions       atomic.Uint64
	compactedVersions atomic.Uint64
	freedBytes        atomic.Uint64
	writes            atomic.Uint64
	reads             atomic.Uint64
	scanRecords       atomic.Uint64

	stop      chan struct{}
	stopOnce  sync.Once
	cleanerWG sync.WaitGroup
}

func Open(config Config) *DB {
	config = config.normalized()
	db := &DB{
		config:    config,
		shards:    make([]*shard, config.Shards),
		snapshots: make(map[string]*Snapshot),
		stop:      make(chan struct{}),
	}
	for index := range db.shards {
		db.shards[index] = &shard{items: make(map[string]*entry)}
	}
	db.cleanerWG.Add(1)
	go db.runCleaner()
	return db
}

func (db *DB) Close() {
	if db == nil {
		return
	}
	db.stopOnce.Do(func() {
		db.closed.Store(true)
		close(db.stop)
	})
	db.cleanerWG.Wait()
	db.snapshotMu.Lock()
	db.snapshots = make(map[string]*Snapshot)
	db.snapshotMu.Unlock()
}

func (db *DB) shardIndex(key string) int {
	hash := uint32(2166136261)
	for index := 0; index < len(key); index++ {
		hash ^= uint32(key[index])
		hash *= 16777619
	}
	return int(hash % uint32(len(db.shards)))
}

func (db *DB) lookup(key string) *entry {
	current := db.shards[db.shardIndex(key)]
	current.mu.RLock()
	found := current.items[key]
	current.mu.RUnlock()
	return found
}

func (db *DB) entryForWrite(key string) (*entry, bool) {
	current := db.shards[db.shardIndex(key)]
	current.mu.RLock()
	found := current.items[key]
	current.mu.RUnlock()
	if found != nil {
		return found, false
	}

	current.mu.Lock()
	defer current.mu.Unlock()
	if found = current.items[key]; found != nil {
		return found, false
	}
	found = &entry{}
	current.items[key] = found
	return found, true
}

func (db *DB) write(key string, value []byte, deleted bool) (*version, error) {
	if db.closed.Load() {
		return nil, ErrClosed
	}
	if key == "" {
		return nil, ErrInvalidKey
	}

	db.commitMu.RLock()
	defer db.commitMu.RUnlock()

	target, created := db.entryForWrite(key)
	if created {
		db.keys.Add(1)
	}
	target.mu.Lock()
	defer target.mu.Unlock()

	estimatedSize := versionSize(key, value)
	if db.memBytes.Load()+estimatedSize > db.config.MemoryLimit {
		return nil, ErrMemoryLimit
	}

	nextSequence := db.seq.Add(1)
	newVersion := newVersion(key, value, nextSequence, deleted, target.head.Load())
	target.head.Store(newVersion)
	db.memBytes.Add(newVersion.size)
	db.versions.Add(1)
	db.writes.Add(1)
	return newVersion, nil
}

func (db *DB) runCleaner() {
	defer db.cleanerWG.Done()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	ticks := 0
	for {
		select {
		case <-db.stop:
			return
		case <-ticker.C:
			now := time.Now()
			expired := db.expireSnapshots(now)
			ticks++
			if expired > 0 {
				db.triggerCompact()
			}
			if ticks%10 == 0 && db.memBytes.Load() > db.config.MemoryLimit/4 {
				db.triggerCompact()
			}
		}
	}
}
