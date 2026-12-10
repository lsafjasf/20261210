package store

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestConcurrentSnapshotWritesScansAndCompaction(t *testing.T) {
	db := Open(Config{Shards: 16, MemoryLimit: 64 << 20, SnapshotTTL: 30 * time.Second})
	t.Cleanup(db.Close)

	const keyCount = 8
	keys := make([]string, keyCount)
	for index := range keys {
		keys[index] = fmt.Sprintf("key-%02d", index)
		if _, err := db.Put(keys[index], []byte("seed")); err != nil {
			t.Fatalf("seed %s: %v", keys[index], err)
		}
	}

	var writes atomic.Int64
	var scanErrors atomic.Int64
	var compactionErrors atomic.Int64
	var snapshotsCreated atomic.Int64

	var writers sync.WaitGroup
	for writer := 0; writer < 4; writer++ {
		writers.Add(1)
		go func(writerID int) {
			defer writers.Done()
			for iteration := 0; iteration < 200; iteration++ {
				key := keys[(writerID+iteration)%keyCount]
				value := fmt.Appendf(nil, "w%d-%04d", writerID, iteration)
				if _, err := db.Put(key, value); err != nil {
					t.Errorf("concurrent Put %s: %v", key, err)
					return
				}
				writes.Add(1)
			}
		}(writer)
	}

	var scanners sync.WaitGroup
	for scanner := 0; scanner < 2; scanner++ {
		scanners.Add(1)
		go func() {
			defer scanners.Done()
			for iteration := 0; iteration < 80; iteration++ {
				snapshot, err := db.NewSnapshotWithTTL(30 * time.Second)
				if err != nil {
					scanErrors.Add(1)
					t.Errorf("NewSnapshot: %v", err)
					return
				}
				snapshotsCreated.Add(1)
				result, err := snapshot.Scan(ScanOptions{Limit: 1000})
				if err != nil {
					scanErrors.Add(1)
					t.Errorf("snapshot scan: %v", err)
					_ = snapshot.Close()
					return
				}
				if len(result.Records) != keyCount {
					scanErrors.Add(1)
					t.Errorf("scan returned %d records, want %d", len(result.Records), keyCount)
				}
				for _, record := range result.Records {
					if record.Sequence > snapshot.Sequence() {
						scanErrors.Add(1)
						t.Errorf("record %s seq %d exceeds snapshot %d", record.Key, record.Sequence, snapshot.Sequence())
					}
				}
				if !snapshot.Close() {
					scanErrors.Add(1)
					t.Errorf("snapshot close returned false")
				}
			}
		}()
	}

	var compactor sync.WaitGroup
	compactor.Add(1)
	go func() {
		defer compactor.Done()
		for iteration := 0; iteration < 120; iteration++ {
			if _, err := db.Compact(context.Background()); err != nil {
				compactionErrors.Add(1)
				t.Errorf("Compact: %v", err)
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()

	writers.Wait()
	scanners.Wait()
	compactor.Wait()

	if scanErrors.Load() != 0 || compactionErrors.Load() != 0 {
		t.Fatalf("errors scans=%d compactions=%d", scanErrors.Load(), compactionErrors.Load())
	}
	if _, err := db.Compact(context.Background()); err != nil {
		t.Fatalf("final Compact: %v", err)
	}
	stats := db.Stats()
	t.Logf("write_count=%d compactions=%d snapshots_created=%d compacted_versions=%d",
		writes.Load(), stats.Compactions, snapshotsCreated.Load(), stats.CompactedVersions)
}
