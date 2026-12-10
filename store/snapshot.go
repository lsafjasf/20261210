package store

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"
)

type Snapshot struct {
	db        *DB
	id        string
	sequence  uint64
	createdAt time.Time
	expiresAt time.Time

	closed  atomic.Bool
	expired atomic.Bool
	readers atomic.Int64
}

type SnapshotInfo struct {
	ID         string    `json:"id"`
	SnapshotID string    `json:"snapshot_id"`
	Sequence   uint64    `json:"sequence"`
	CreatedAt  time.Time `json:"created_at"`
	ExpiresAt  time.Time `json:"expires_at"`
	TTLSeconds float64   `json:"ttl_seconds"`
}

func (snapshot *Snapshot) ID() string { return snapshot.id }

func (snapshot *Snapshot) Sequence() uint64 { return snapshot.sequence }

func (snapshot *Snapshot) Info() SnapshotInfo {
	return SnapshotInfo{
		ID:         snapshot.id,
		SnapshotID: snapshot.id,
		Sequence:   snapshot.sequence,
		CreatedAt:  snapshot.createdAt,
		ExpiresAt:  snapshot.expiresAt,
		TTLSeconds: snapshot.expiresAt.Sub(snapshot.createdAt).Seconds(),
	}
}

func (snapshot *Snapshot) pin() bool {
	db := snapshot.db
	db.snapshotMu.Lock()
	defer db.snapshotMu.Unlock()
	if snapshot.closed.Load() || snapshot.expired.Load() || !time.Now().Before(snapshot.expiresAt) {
		return false
	}
	snapshot.readers.Add(1)
	return true
}

func (snapshot *Snapshot) unpin() { snapshot.readers.Add(-1) }

// NewSnapshotWithTTL registers a fixed sequence. compactMu is held across
// registration so an active snapshot always has an anchor while compaction
// runs; ordinary writes only take the shared commit lock and never stop.
func (db *DB) NewSnapshotWithTTL(ttl time.Duration) (*Snapshot, error) {
	if db.closed.Load() {
		return nil, ErrClosed
	}
	capTTL := db.config.SnapshotTTL
	if capTTL <= 0 || capTTL > MaxSnapshotTTL {
		capTTL = MaxSnapshotTTL
	}
	if ttl <= 0 {
		ttl = capTTL
	}
	if ttl > capTTL {
		ttl = capTTL
	}

	db.compactMu.Lock()
	defer db.compactMu.Unlock()
	db.commitMu.Lock()
	defer db.commitMu.Unlock()

	sequence := db.seq.Load()
	now := time.Now()

	db.snapshotMu.Lock()
	db.nextSnapshotID++
	id := fmt.Sprintf("snap-%016d", db.nextSnapshotID)
	snapshot := &Snapshot{
		db:        db,
		id:        id,
		sequence:  sequence,
		createdAt: now,
		expiresAt: now.Add(ttl),
	}
	db.snapshots[id] = snapshot
	db.snapshotMu.Unlock()

	db.snapshotsCreated.Add(1)
	return snapshot, nil
}

func (db *DB) SnapshotByID(id string) (*Snapshot, error) {
	if db.closed.Load() {
		return nil, ErrClosed
	}
	db.snapshotMu.Lock()
	snapshot := db.snapshots[id]
	if snapshot != nil && !snapshot.closed.Load() && !snapshot.expired.Load() && !time.Now().Before(snapshot.expiresAt) {
		snapshot.expired.Store(true)
		db.snapshotsExpired.Add(1)
	}
	db.snapshotMu.Unlock()

	if snapshot == nil || snapshot.closed.Load() || snapshot.expired.Load() {
		return nil, ErrSnapshotMissing
	}
	return snapshot, nil
}

func (db *DB) expireSnapshots(now time.Time) int {
	db.snapshotMu.Lock()
	defer db.snapshotMu.Unlock()

	expired := 0
	for id, snapshot := range db.snapshots {
		if snapshot.closed.Load() {
			delete(db.snapshots, id)
			continue
		}
		if !snapshot.expired.Load() && !now.Before(snapshot.expiresAt) {
			snapshot.expired.Store(true)
			expired++
		}
		if snapshot.expired.Load() && snapshot.readers.Load() == 0 {
			delete(db.snapshots, id)
		}
	}
	if expired > 0 {
		db.snapshotsExpired.Add(uint64(expired))
	}
	return expired
}

func (db *DB) CloseSnapshot(id string) bool {
	db.snapshotMu.Lock()
	snapshot := db.snapshots[id]
	if snapshot != nil {
		snapshot.closed.Store(true)
		delete(db.snapshots, id)
	}
	db.snapshotMu.Unlock()
	if snapshot != nil {
		db.triggerCompact()
	}
	return snapshot != nil
}

func (db *DB) ExpireSnapshot(id string) bool {
	db.snapshotMu.Lock()
	snapshot := db.snapshots[id]
	if snapshot != nil && !snapshot.closed.Load() && !snapshot.expired.Load() {
		snapshot.expired.Store(true)
		db.snapshotsExpired.Add(1)
	}
	if snapshot != nil && snapshot.readers.Load() == 0 {
		delete(db.snapshots, id)
	}
	db.snapshotMu.Unlock()
	if snapshot != nil {
		db.triggerCompact()
	}
	return snapshot != nil
}

func (db *DB) ActiveSnapshots() int {
	db.expireSnapshots(time.Now())
	db.snapshotMu.Lock()
	defer db.snapshotMu.Unlock()
	active := 0
	for _, snapshot := range db.snapshots {
		if !snapshot.closed.Load() && !snapshot.expired.Load() {
			active++
		}
	}
	return active
}

func (db *DB) minSnapshotSequence() uint64 {
	db.expireSnapshots(time.Now())
	db.snapshotMu.Lock()
	defer db.snapshotMu.Unlock()

	minimum := ^uint64(0)
	for _, snapshot := range db.snapshots {
		if snapshot.closed.Load() {
			continue
		}
		if snapshot.expired.Load() && snapshot.readers.Load() == 0 {
			continue
		}
		if snapshot.sequence < minimum {
			minimum = snapshot.sequence
		}
	}
	return minimum
}

func (snapshot *Snapshot) Get(key string) (Record, error) {
	if !snapshot.pin() {
		return Record{}, ErrSnapshotExpired
	}
	defer snapshot.unpin()
	return snapshot.db.GetAt(key, snapshot.sequence)
}

func (snapshot *Snapshot) Scan(options ScanOptions) (ScanResult, error) {
	if !snapshot.pin() {
		return ScanResult{}, ErrSnapshotExpired
	}
	defer snapshot.unpin()
	return snapshot.db.ScanAt(snapshot.sequence, options)
}

func (snapshot *Snapshot) Close() bool {
	if snapshot == nil || snapshot.closed.Load() {
		return false
	}
	return snapshot.db.CloseSnapshot(snapshot.id)
}

func (db *DB) triggerCompact() {
	if db.compactScheduled.CompareAndSwap(false, true) {
		go func() {
			defer db.compactScheduled.Store(false)
			_, _ = db.Compact(context.Background())
		}()
	}
}
