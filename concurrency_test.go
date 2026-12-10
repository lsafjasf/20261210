package rangeconverge

import (
	"fmt"
	"hash/fnv"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type chaosStats struct {
	scans                int64
	restarts             int64
	compactions          int64
	writes               int64
	closedScanRetries    int64
	visibilityErrors     int64
	duplicateKeys        int64
	unexpectedScanErrors int64
}

func fingerprintRows(rows []ScanRow) uint64 {
	hash := fnv.New64a()
	for _, row := range rows {
		_, _ = hash.Write(row.Key)
		_, _ = hash.Write([]byte{':'})
		_, _ = hash.Write(row.Value)
		_, _ = hash.Write([]byte{'\n'})
	}
	return hash.Sum64()
}

func TestConcurrentScanRestartCompactionKeepsBoundaryCoherent(t *testing.T) {
	dir := t.TempDir()
	handle, err := OpenHandle(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = handle.Close() })

	const keyCount = 1200
	initial := make([]Put, keyCount)
	for i := 0; i < keyCount; i++ {
		initial[i] = Put{Key: testKey(i), Value: []byte(chaosValue(i, 0))}
	}
	if err := handle.PutMany(initial); err != nil {
		t.Fatal(err)
	}
	report, err := handle.Engine().Compact()
	if err != nil {
		t.Fatal(err)
	}
	t.Logf(
		"initial compaction output=%d filtered=%d",
		report.OutputRecords,
		report.InputRecords-report.OutputRecords,
	)

	var stats chaosStats
	var writeVersion int64
	stop := make(chan struct{})
	var workers sync.WaitGroup

	workers.Add(1)
	go func() {
		defer workers.Done()
		rng := rand.New(rand.NewSource(101))
		ticker := time.NewTicker(2 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				index := rng.Intn(keyCount)
				version := atomic.AddInt64(&writeVersion, 1)
				if err := handle.Put(
					testKey(index),
					[]byte(chaosValue(index, int(version))),
				); err == nil {
					atomic.AddInt64(&stats.writes, 1)
				}
			}
		}
	}()

	workers.Add(1)
	go func() {
		defer workers.Done()
		rng := rand.New(rand.NewSource(202))
		ticker := time.NewTicker(9 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				start := rng.Intn(keyCount - 220)
				end := start + 100 + rng.Intn(220)
				if end > keyCount {
					end = keyCount
				}
				_, _ = handle.DeleteRange(testKey(start), testKey(end))
			}
		}
	}()

	workers.Add(1)
	go func() {
		defer workers.Done()
		ticker := time.NewTicker(22 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				if _, err := handle.Compact(); err == nil {
					atomic.AddInt64(&stats.compactions, 1)
				}
			}
		}
	}()

	workers.Add(1)
	go func() {
		defer workers.Done()
		ticker := time.NewTicker(34 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				if err := handle.Restart(); err == nil {
					atomic.AddInt64(&stats.restarts, 1)
				}
			}
		}
	}()

	for scanner := 0; scanner < 4; scanner++ {
		workers.Add(1)
		go func(scannerID int) {
			defer workers.Done()
			rng := rand.New(rand.NewSource(int64(300 + scannerID)))
			for {
				select {
				case <-stop:
					return
				default:
				}
				engine := handle.Engine()
				if engine == nil {
					atomic.AddInt64(&stats.closedScanRetries, 1)
					time.Sleep(time.Millisecond)
					continue
				}
				var previous []byte
				_, err := engine.ScanStreamView(
					ScanOptions{},
					func(row ScanRow, view BoundaryView) error {
						if previous != nil && compareBytes(previous, row.Key) >= 0 {
							atomic.AddInt64(&stats.duplicateKeys, 1)
						}
						previous = append(previous[:0], row.Key...)
						for _, boundary := range view {
							if bytesContains(
								row.Key,
								boundary.Start,
								boundary.End,
							) && boundary.Seq >= row.Seq {
								atomic.AddInt64(&stats.visibilityErrors, 1)
								break
							}
						}
						return nil
					},
				)
				if err != nil {
					if err == ErrClosed {
						atomic.AddInt64(&stats.closedScanRetries, 1)
					} else {
						atomic.AddInt64(&stats.unexpectedScanErrors, 1)
					}
					time.Sleep(time.Millisecond)
					continue
				}
				atomic.AddInt64(&stats.scans, 1)
				if rng.Intn(3) == 0 {
					time.Sleep(time.Millisecond)
				}
			}
		}(scanner)
	}

	time.Sleep(1500 * time.Millisecond)
	close(stop)
	workers.Wait()

	if atomic.LoadInt64(&stats.unexpectedScanErrors) != 0 {
		t.Fatalf("unexpected scan errors=%d", stats.unexpectedScanErrors)
	}
	if atomic.LoadInt64(&stats.visibilityErrors) != 0 ||
		atomic.LoadInt64(&stats.duplicateKeys) != 0 {
		t.Fatalf(
			"invariant violations visibility=%d duplicates=%d",
			stats.visibilityErrors,
			stats.duplicateKeys,
		)
	}
	t.Logf(
		"scans=%d restarts=%d compactions=%d writes=%d closedOrCanceledScans=%d visibilityErrors=%d duplicateKeys=%d",
		stats.scans, stats.restarts, stats.compactions, stats.writes,
		stats.closedScanRetries, stats.visibilityErrors, stats.duplicateKeys,
	)

	before, err := handle.Engine().ScanAll(ScanOptions{})
	if err != nil {
		t.Fatal(err)
	}
	expected := make([]ScanRow, 0, len(before))
	for _, row := range before {
		index := parseTestKey(t, row.Key)
		if index < 200 || index >= 800 {
			expected = append(expected, row)
		}
	}
	if _, err := handle.DeleteRange(testKey(200), testKey(800)); err != nil {
		t.Fatal(err)
	}
	if _, err := handle.Compact(); err != nil {
		t.Fatal(err)
	}
	if err := handle.Restart(); err != nil {
		t.Fatal(err)
	}
	after, err := handle.Engine().ScanAll(ScanOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(after) != len(expected) ||
		fingerprintRows(after) != fingerprintRows(expected) {
		t.Fatalf(
			"recovery mismatch after final boundary: after=%d expected=%d fingerprint=%016x/%016x",
			len(after), len(expected), fingerprintRows(after), fingerprintRows(expected),
		)
	}
}

func bytesContains(key, start, end []byte) bool {
	return compareBytes(key, start) >= 0 && compareBytes(key, end) < 0
}

func chaosValue(index, version int) string {
	return fmt.Sprintf("chaos-%06d-v%d", index, version)
}
