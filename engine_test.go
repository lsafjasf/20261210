package rangeconverge

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func testKey(index int) []byte {
	return []byte(fmt.Sprintf("key-%06d", index))
}

func openTestEngine(t *testing.T) *Engine {
	t.Helper()
	engine, err := Open(t.TempDir())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = engine.Close() })
	return engine
}

func requireCount(t *testing.T, engine *Engine, expected int) []ScanRow {
	t.Helper()
	rows, err := engine.ScanAll(ScanOptions{})
	if err != nil {
		t.Fatalf("ScanAll: %v", err)
	}
	if len(rows) != expected {
		t.Fatalf(
			"scan count = %d, want %d; first rows=%v",
			len(rows), expected, rows[:minInt(3, len(rows))],
		)
	}
	return rows
}

func minInt(left, right int) int {
	if left < right {
		return left
	}
	return right
}

func TestRangeDeleteConvergesAcrossLayersCompactionAndRestart(t *testing.T) {
	dir := t.TempDir()
	engine, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	const total = 1200
	puts := make([]Put, total)
	for i := 0; i < total; i++ {
		puts[i] = Put{Key: testKey(i), Value: []byte(fmt.Sprintf("value-%06d", i))}
	}
	if err := engine.PutMany(puts); err != nil {
		t.Fatal(err)
	}
	if report, err := engine.Compact(); err != nil || report.OutputRecords != total {
		t.Fatalf("initial compact report=%+v err=%v", report, err)
	}
	if _, err := engine.DeleteRange(testKey(400), testKey(600)); err != nil {
		t.Fatal(err)
	}
	rows := requireCount(t, engine, 1000)
	for _, row := range rows {
		index := parseTestKey(t, row.Key)
		if index >= 400 && index < 600 {
			t.Fatalf("deleted key visible before compaction: %s", row.Key)
		}
	}
	if _, err := engine.Compact(); err != nil {
		t.Fatal(err)
	}
	rows = requireCount(t, engine, 1000)
	if engine.TableCount() != 1 {
		t.Fatalf("table count after convergence = %d, want 1", engine.TableCount())
	}
	for _, row := range rows {
		index := parseTestKey(t, row.Key)
		if index >= 400 && index < 600 {
			t.Fatalf("deleted key survived compaction: %s", row.Key)
		}
		if !bytes.HasPrefix(row.Value, []byte("value-")) {
			t.Fatalf("unexpected value %q", row.Value)
		}
	}
	if err := engine.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	rows = requireCount(t, reopened, 1000)
	for _, row := range rows {
		index := parseTestKey(t, row.Key)
		if index >= 400 && index < 600 {
			t.Fatalf("deleted key survived restart: %s", row.Key)
		}
	}
	if reopened.BoundaryCount() != 1 {
		t.Fatalf("boundaries after restart = %d, want 1", reopened.BoundaryCount())
	}
}

func parseTestKey(t *testing.T, key []byte) int {
	t.Helper()
	var index int
	if _, err := fmt.Sscanf(string(key), "key-%d", &index); err != nil {
		t.Fatalf("parse key %q: %v", key, err)
	}
	return index
}

func TestWriteAfterRangeDeleteRemainsVisible(t *testing.T) {
	engine := openTestEngine(t)
	key := []byte("key-000000")
	if err := engine.Put(key, []byte("old")); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.DeleteRange(testKey(0), testKey(1)); err != nil {
		t.Fatal(err)
	}
	requireCount(t, engine, 0)
	if err := engine.Put(key, []byte("new-after-boundary")); err != nil {
		t.Fatal(err)
	}
	rows := requireCount(t, engine, 1)
	if string(rows[0].Value) != "new-after-boundary" {
		t.Fatalf("value = %q", rows[0].Value)
	}
	if _, err := engine.Compact(); err != nil {
		t.Fatal(err)
	}
	rows = requireCount(t, engine, 1)
	if string(rows[0].Value) != "new-after-boundary" {
		t.Fatalf("compacted value = %q", rows[0].Value)
	}
}

func TestDuplicateVersionsAndPointDeleteCollapse(t *testing.T) {
	engine := openTestEngine(t)
	key := []byte("hot-key")
	if err := engine.Put(key, []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Compact(); err != nil {
		t.Fatal(err)
	}
	if err := engine.Put(key, []byte("v2")); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Compact(); err != nil {
		t.Fatal(err)
	}
	rows := requireCount(t, engine, 1)
	if string(rows[0].Value) != "v2" {
		t.Fatalf("latest version = %q", rows[0].Value)
	}
	if err := engine.Delete(key); err != nil {
		t.Fatal(err)
	}
	requireCount(t, engine, 0)
	if _, err := engine.Compact(); err != nil {
		t.Fatal(err)
	}
	requireCount(t, engine, 0)
}

func TestTornWALTailIsIgnored(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "wal.log")
	file, err := os.OpenFile(walPath, os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	valid := []Entry{{Key: []byte("durable"), Value: []byte("yes"), Seq: 7}}
	if err := writeWALBatch(file, valid); err != nil {
		t.Fatal(err)
	}
	if _, err := file.Write([]byte("RGW1\x00\x00\x00\x10broken-tail")); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	engine, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	rows := requireCount(t, engine, 1)
	if string(rows[0].Key) != "durable" || string(rows[0].Value) != "yes" {
		t.Fatalf("recovered row = %+v", rows[0])
	}
}

func TestCompactionDelayPolicyAllowsTenMinutes(t *testing.T) {
	base := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	policy := NewCompactionDelayPolicy(10*time.Minute, 2)
	policy.Now = func() time.Time {
		return base.Add(9*time.Minute + 59*time.Second)
	}
	if policy.Due(base, 2) {
		t.Fatal("compaction became due at 9m59s")
	}
	policy.Now = func() time.Time { return base.Add(10 * time.Minute) }
	if !policy.Due(base, 2) {
		t.Fatal("compaction was not due at exactly 10m")
	}
	if policy.Due(base, 1) || !policy.TableGateWorks(2) {
		t.Fatal("minimum table gate did not work")
	}
}
