package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

func testDB(t *testing.T, memory uint64, ttl time.Duration) *DB {
	t.Helper()
	db := Open(Config{Shards: 8, MemoryLimit: memory, SnapshotTTL: ttl})
	t.Cleanup(db.Close)
	return db
}

func putTestValue(t *testing.T, db *DB, key, value string) Record {
	t.Helper()
	record, err := db.Put(key, []byte(value))
	if err != nil {
		t.Fatalf("Put(%q): %v", key, err)
	}
	return record
}

func TestPutGetAndSequence(t *testing.T) {
	db := testDB(t, 1<<20, time.Second)
	first := putTestValue(t, db, "hot", "v1")
	if first.Sequence != 1 {
		t.Fatalf("first sequence = %d, want 1", first.Sequence)
	}
	second := putTestValue(t, db, "hot", "v2")
	if second.Sequence != 2 {
		t.Fatalf("second sequence = %d, want 2", second.Sequence)
	}

	got, err := db.Get("hot")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if string(got.Value) != "v2" || got.Sequence != 2 {
		t.Fatalf("Get = %q seq %d, want v2/2", got.Value, got.Sequence)
	}
	if _, err := db.Get("missing"); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("missing Get error = %v, want ErrKeyNotFound", err)
	}
}

func TestSnapshotPinsOneVersion(t *testing.T) {
	db := testDB(t, 1<<20, time.Second)
	putTestValue(t, db, "hot", "old")
	snapshot, err := db.NewSnapshotWithTTL(time.Minute)
	if err != nil {
		t.Fatalf("NewSnapshot: %v", err)
	}
	defer snapshot.Close()
	if snapshot.Sequence() != 1 {
		t.Fatalf("snapshot sequence = %d, want 1", snapshot.Sequence())
	}

	putTestValue(t, db, "hot", "new")
	snapshotValue, err := snapshot.Get("hot")
	if err != nil {
		t.Fatalf("snapshot Get: %v", err)
	}
	if string(snapshotValue.Value) != "old" || snapshotValue.Sequence != 1 {
		t.Fatalf("snapshot value = %q seq %d, want old/1", snapshotValue.Value, snapshotValue.Sequence)
	}
	current, err := db.Get("hot")
	if err != nil {
		t.Fatalf("current Get: %v", err)
	}
	if string(current.Value) != "new" || current.Sequence != 2 {
		t.Fatalf("current value = %q seq %d, want new/2", current.Value, current.Sequence)
	}

	result, err := snapshot.Scan(ScanOptions{Limit: 10})
	if err != nil {
		t.Fatalf("snapshot Scan: %v", err)
	}
	if len(result.Records) != 1 || result.Records[0].Key != "hot" || string(result.Records[0].Value) != "old" {
		t.Fatalf("scan = %+v, want one old hot record", result.Records)
	}
}

func TestSnapshotScanRangePrefixAndLimit(t *testing.T) {
	db := testDB(t, 1<<20, time.Second)
	for _, key := range []string{"a-1", "a-2", "b-1"} {
		putTestValue(t, db, key, "value")
	}
	snapshot, err := db.NewSnapshotWithTTL(time.Second)
	if err != nil {
		t.Fatalf("NewSnapshot: %v", err)
	}
	defer snapshot.Close()

	prefixResult, err := snapshot.Scan(ScanOptions{Prefix: "a"})
	if err != nil {
		t.Fatalf("prefix scan: %v", err)
	}
	if len(prefixResult.Records) != 2 || prefixResult.Records[0].Key != "a-1" || prefixResult.Records[1].Key != "a-2" {
		t.Fatalf("prefix records = %v", prefixResult.Records)
	}

	rangeResult, err := snapshot.Scan(ScanOptions{Start: "a-1", End: "b-1"})
	if err != nil {
		t.Fatalf("range scan: %v", err)
	}
	if len(rangeResult.Records) != 2 {
		t.Fatalf("range records = %v, want a-1 and a-2", rangeResult.Records)
	}

	limitResult, err := snapshot.Scan(ScanOptions{Limit: 1})
	if err != nil {
		t.Fatalf("limit scan: %v", err)
	}
	if len(limitResult.Records) != 1 || !limitResult.Truncated {
		t.Fatalf("limit result = %+v, want one record and truncated", limitResult)
	}

	if _, err := snapshot.Scan(ScanOptions{Start: "z", End: "a"}); !errors.Is(err, ErrInvalidRange) {
		t.Fatalf("invalid range error = %v, want ErrInvalidRange", err)
	}
	if _, err := snapshot.Scan(ScanOptions{Limit: -1}); !errors.Is(err, ErrScanLimit) {
		t.Fatalf("negative limit error = %v, want ErrScanLimit", err)
	}
}

func TestCompactionKeepsSnapshotBoundaryAndReclaimsAfterClose(t *testing.T) {
	db := testDB(t, 1<<20, 30*time.Second)
	for index := 1; index <= 10; index++ {
		putTestValue(t, db, "hot", fmt.Sprintf("v-%04d", index))
	}
	snapshot, err := db.NewSnapshotWithTTL(30 * time.Second)
	if err != nil {
		t.Fatalf("NewSnapshot: %v", err)
	}
	for index := 11; index <= 100; index++ {
		putTestValue(t, db, "hot", fmt.Sprintf("v-%04d", index))
	}

	removed, err := db.Compact(context.Background())
	if err != nil {
		t.Fatalf("Compact with snapshot: %v", err)
	}
	if removed != 9 {
		t.Fatalf("first compaction removed = %d, want 9", removed)
	}
	pinned, err := snapshot.Get("hot")
	if err != nil {
		t.Fatalf("pinned Get after compaction: %v", err)
	}
	if pinned.Sequence != 10 || string(pinned.Value) != "v-0010" {
		t.Fatalf("pinned = %q seq %d, want v-0010/10", pinned.Value, pinned.Sequence)
	}
	current, err := db.Get("hot")
	if err != nil {
		t.Fatalf("current Get after compaction: %v", err)
	}
	if current.Sequence != 100 || string(current.Value) != "v-0100" {
		t.Fatalf("current = %q seq %d, want v-0100/100", current.Value, current.Sequence)
	}

	if !snapshot.Close() {
		t.Fatal("snapshot Close returned false")
	}
	removed, err = db.Compact(context.Background())
	if err != nil {
		t.Fatalf("Compact after close: %v", err)
	}
	if removed != 90 {
		t.Fatalf("second compaction removed = %d, want 90 remaining nodes", removed)
	}
	if stats := db.Stats(); stats.Versions != 1 {
		t.Fatalf("versions after reclaim = %d, want 1", stats.Versions)
	}
}

func TestMemoryLimitReclaimsUnpinnedVersions(t *testing.T) {
	db := testDB(t, 4096, time.Second)
	value := strings.Repeat("x", 200)
	sawLimit := false
	for index := 0; index < 40; index++ {
		_, err := db.Put("hot", []byte(value))
		if errors.Is(err, ErrMemoryLimit) {
			sawLimit = true
			break
		}
		if err != nil {
			t.Fatalf("Put %d: %v", index, err)
		}
	}
	if !sawLimit {
		t.Fatal("expected ErrMemoryLimit before compaction")
	}
	if _, err := db.Compact(context.Background()); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if _, err := db.Put("hot", []byte(value)); err != nil {
		t.Fatalf("Put after reclaim: %v", err)
	}
	if stats := db.Stats(); stats.MemoryBytes > 2000 {
		t.Fatalf("memory after reclaim and one write = %d, want about one version", stats.MemoryBytes)
	}
}

func TestMemoryLimitFailsWhileSnapshotPinsHistory(t *testing.T) {
	db := testDB(t, 2048, time.Second)
	value := strings.Repeat("y", 200)
	putTestValue(t, db, "hot", value)
	snapshot, err := db.NewSnapshotWithTTL(time.Second)
	if err != nil {
		t.Fatalf("NewSnapshot: %v", err)
	}
	defer snapshot.Close()

	sawLimit := false
	for index := 0; index < 30; index++ {
		_, err := db.Put("hot", []byte(value))
		if errors.Is(err, ErrMemoryLimit) {
			sawLimit = true
			break
		}
		if err != nil {
			t.Fatalf("Put %d: %v", index, err)
		}
	}
	if !sawLimit {
		t.Fatal("expected memory limit while snapshot pins old anchor")
	}
}
