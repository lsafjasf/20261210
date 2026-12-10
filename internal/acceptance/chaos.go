package acceptance

import (
	"bytes"
	"errors"
	"fmt"
	"hash/fnv"
	"math/rand"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"rangeconverge"
)

type chaosCounters struct {
	scans              int64
	restarts           int64
	compactions        int64
	writes             int64
	closedRetries      int64
	visibilityErrors   int64
	duplicateKeys      int64
	scanErrors         int64
	recoveryMismatches int64
}

func RunChaos(cfg Parameters) ConvergenceReport {
	report := ConvergenceReport{TrialFailures: make([]string, 0, cfg.ChaosTrials)}
	for trial := 0; trial < cfg.ChaosTrials; trial++ {
		counters, err := runChaosTrial(trial, cfg)
		report.Scans += counters.scans
		report.Restarts += counters.restarts
		report.Compactions += counters.compactions
		report.Writes += counters.writes
		report.ClosedScanRetries += counters.closedRetries
		report.VisibilityErrors += counters.visibilityErrors
		report.DuplicateKeys += counters.duplicateKeys
		report.RecoveryMismatches += counters.recoveryMismatches
		if err != nil {
			report.TrialFailures = append(
				report.TrialFailures,
				fmt.Sprintf("trial-%d: %v", trial, err),
			)
			continue
		}
		report.Trials++
	}
	return report
}

func runChaosTrial(trial int, cfg Parameters) (chaosCounters, error) {
	var counters chaosCounters
	dir := filepath.Join(cfg.DataDir, "chaos", fmt.Sprintf("trial-%02d", trial))
	handle, err := rangeconverge.OpenHandle(dir)
	if err != nil {
		return counters, err
	}
	defer handle.Close()

	keyCount := cfg.ChaosKeys
	for start := 0; start < keyCount; start += 500 {
		end := minInt(start+500, keyCount)
		puts := make([]rangeconverge.Put, 0, end-start)
		for index := start; index < end; index++ {
			puts = append(puts, rangeconverge.Put{
				Key:   ChaosKey(index),
				Value: DeterministicValue(index, cfg.ValueSizeBytes),
			})
		}
		if err := handle.PutMany(puts); err != nil {
			return counters, err
		}
	}
	if _, err := handle.Compact(); err != nil {
		return counters, err
	}

	stop := make(chan struct{})
	var workers sync.WaitGroup
	addWorker := func() { workers.Add(1) }

	addWorker()
	go func() {
		defer workers.Done()
		rng := rand.New(rand.NewSource(int64(1000 + trial)))
		ticker := time.NewTicker(4 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				index := rng.Intn(keyCount)
				value := DeterministicValue(index, cfg.ValueSizeBytes)
				if err := handle.Put(ChaosKey(index), value); err == nil {
					atomic.AddInt64(&counters.writes, 1)
				}
			}
		}
	}()

	addWorker()
	go func() {
		defer workers.Done()
		rng := rand.New(rand.NewSource(int64(2000 + trial)))
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				start := rng.Intn(keyCount * 4 / 5)
				end := start + keyCount/10 + rng.Intn(keyCount/5)
				if end > keyCount {
					end = keyCount
				}
				_, _ = handle.DeleteRange(ChaosKey(start), ChaosKey(end))
			}
		}
	}()

	addWorker()
	go func() {
		defer workers.Done()
		ticker := time.NewTicker(18 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				if _, err := handle.Compact(); err == nil {
					atomic.AddInt64(&counters.compactions, 1)
				}
			}
		}
	}()

	addWorker()
	go func() {
		defer workers.Done()
		ticker := time.NewTicker(28 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				if err := handle.Restart(); err == nil {
					atomic.AddInt64(&counters.restarts, 1)
				}
			}
		}
	}()

	for scanner := 0; scanner < 3; scanner++ {
		addWorker()
		go func(scannerID int) {
			defer workers.Done()
			rng := rand.New(rand.NewSource(int64(3000 + trial*10 + scannerID)))
			for {
				select {
				case <-stop:
					return
				default:
				}
				engine := handle.Engine()
				if engine == nil {
					atomic.AddInt64(&counters.closedRetries, 1)
					time.Sleep(time.Millisecond)
					continue
				}
				var previous []byte
				_, err := engine.ScanStreamView(
					rangeconverge.ScanOptions{},
					func(row rangeconverge.ScanRow, view rangeconverge.BoundaryView) error {
						if previous != nil && bytes.Compare(previous, row.Key) >= 0 {
							atomic.AddInt64(&counters.duplicateKeys, 1)
						}
						previous = append(previous[:0], row.Key...)
						for _, boundary := range view {
							if bytes.Compare(row.Key, boundary.Start) >= 0 &&
								bytes.Compare(row.Key, boundary.End) < 0 &&
								boundary.Seq >= row.Seq {
								atomic.AddInt64(&counters.visibilityErrors, 1)
								break
							}
						}
						return nil
					},
				)
				if err != nil {
					if errors.Is(err, rangeconverge.ErrClosed) {
						atomic.AddInt64(&counters.closedRetries, 1)
					} else {
						atomic.AddInt64(&counters.scanErrors, 1)
					}
					time.Sleep(time.Millisecond)
					continue
				}
				atomic.AddInt64(&counters.scans, 1)
				if rng.Intn(2) == 0 {
					time.Sleep(time.Millisecond)
				}
			}
		}(scanner)
	}

	time.Sleep(time.Duration(cfg.ChaosDurationMS) * time.Millisecond)
	close(stop)
	workers.Wait()

	if atomic.LoadInt64(&counters.scanErrors) != 0 {
		return counters, fmt.Errorf("unexpected scan errors=%d", counters.scanErrors)
	}

	before, err := handle.Engine().ScanAll(rangeconverge.ScanOptions{})
	if err != nil {
		return counters, err
	}
	deleteStart := keyCount * 2 / 5
	deleteEnd := keyCount * 3 / 5
	expected := make([]rangeconverge.ScanRow, 0, len(before))
	for _, row := range before {
		index, ok := ParseKeyIndex(row.Key, "chaos-key-")
		if !ok || index < deleteStart || index >= deleteEnd {
			expected = append(expected, row)
		}
	}
	if _, err := handle.DeleteRange(ChaosKey(deleteStart), ChaosKey(deleteEnd)); err != nil {
		return counters, err
	}
	if _, err := handle.Compact(); err != nil {
		return counters, err
	}
	atomic.AddInt64(&counters.restarts, 1)
	if err := handle.Restart(); err != nil {
		return counters, err
	}
	after, err := handle.Engine().ScanAll(rangeconverge.ScanOptions{})
	if err != nil {
		return counters, err
	}
	if len(after) != len(expected) ||
		scanFingerprint(after) != scanFingerprint(expected) {
		atomic.AddInt64(&counters.recoveryMismatches, 1)
		return counters, fmt.Errorf(
			"recovery mismatch after final boundary: after=%d expected=%d",
			len(after), len(expected),
		)
	}
	return counters, nil
}

func scanFingerprint(rows []rangeconverge.ScanRow) uint64 {
	hash := fnv.New64a()
	for _, row := range rows {
		_, _ = hash.Write(row.Key)
		_, _ = hash.Write([]byte{':'})
		_, _ = hash.Write(row.Value)
		_, _ = hash.Write([]byte{'\n'})
	}
	return hash.Sum64()
}

func minInt(left, right int) int {
	if left < right {
		return left
	}
	return right
}
