package acceptance

import (
	"bytes"
	"fmt"
	"hash"
	"hash/fnv"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"rangeconverge"
)

func RunPerformance(cfg Parameters) (PerformanceReport, error) {
	report := PerformanceReport{
		Records:          cfg.Records,
		ValueSizeBytes:   cfg.ValueSizeBytes,
		ScanRuns:         cfg.ScanRuns,
		DeleteStartIndex: cfg.Records * 2 / 5,
		DeleteEndIndex:   cfg.Records * 3 / 5,
	}
	dir := filepath.Join(cfg.DataDir, "performance")
	handle, err := rangeconverge.OpenHandle(dir)
	if err != nil {
		return report, err
	}
	defer handle.Close()
	engine := handle.Engine()

	started := time.Now()
	const batchSize = 2000
	for start := 0; start < cfg.Records; start += batchSize {
		end := minInt(start+batchSize, cfg.Records)
		puts := make([]rangeconverge.Put, 0, end-start)
		for index := start; index < end; index++ {
			puts = append(puts, rangeconverge.Put{
				Key:   PerformanceKey(index),
				Value: DeterministicValue(index, cfg.ValueSizeBytes),
			})
		}
		if err := handle.PutMany(puts); err != nil {
			return report, err
		}
	}
	report.LoadElapsedMS = elapsedMS(started)

	started = time.Now()
	if _, err := engine.Compact(); err != nil {
		return report, err
	}
	report.InitialCompactionMS = elapsedMS(started)

	baselineHash := fnv.New64a()
	started = time.Now()
	baselineCount, orderErrors, duplicateKeys, err := scanOrdered(engine, baselineHash)
	if err != nil {
		return report, err
	}
	report.FullScanElapsedMS = elapsedMS(started)
	report.FullScanRecords = baselineCount
	report.BaselineFingerprint = fmt.Sprintf("%016x", baselineHash.Sum64())
	report.OrderErrors += orderErrors
	report.DuplicateKeys += duplicateKeys

	deleteStart := report.DeleteStartIndex
	deleteEnd := report.DeleteEndIndex
	if _, err := engine.DeleteRange(
		PerformanceKey(deleteStart),
		PerformanceKey(deleteEnd),
	); err != nil {
		return report, err
	}
	report.PostDeleteExpectedCount = cfg.Records - (deleteEnd - deleteStart)

	postHash := fnv.New64a()
	postCount, _, _, err := scanOrdered(engine, postHash)
	if err != nil {
		return report, err
	}
	report.PostDeleteFingerprint = fmt.Sprintf("%016x", postHash.Sum64())
	expectedHash := fnv.New64a()
	for index := 0; index < cfg.Records; index++ {
		if index >= deleteStart && index < deleteEnd {
			continue
		}
		writeFingerprintPair(
			expectedHash,
			PerformanceKey(index),
			DeterministicValue(index, cfg.ValueSizeBytes),
		)
	}
	report.ExpectedSurvivingFingerprint = fmt.Sprintf("%016x", expectedHash.Sum64())
	report.FingerprintMatch = postCount == report.PostDeleteExpectedCount &&
		report.PostDeleteFingerprint == report.ExpectedSurvivingFingerprint

	concurrentCompactions := 16
	if cfg.Records < 1_000_000 {
		concurrentCompactions = 4
	}
	report.ConcurrentCompactions = concurrentCompactions
	stopCompactors := make(chan struct{})
	var compactionWorkers sync.WaitGroup
	var compactionCalls int64
	for worker := 0; worker < concurrentCompactions; worker++ {
		compactionWorkers.Add(1)
		go func() {
			defer compactionWorkers.Done()
			for {
				select {
				case <-stopCompactors:
					return
				default:
				}
				if _, err := handle.Compact(); err == nil {
					atomic.AddInt64(&compactionCalls, 1)
				}
			}
		}()
	}

	samples := make([]float64, 0, cfg.ScanRuns)
	for run := 0; run < cfg.ScanRuns; run++ {
		started = time.Now()
		_, orderErrors, duplicateKeys, err := scanOrdered(engine, nil)
		if err != nil {
			close(stopCompactors)
			compactionWorkers.Wait()
			return report, err
		}
		samples = append(samples, elapsedMS(started))
		report.OrderErrors += orderErrors
		report.DuplicateKeys += duplicateKeys
	}
	close(stopCompactors)
	compactionWorkers.Wait()

	report.LatencySamplesMS = samples
	report.ScanP50MS = percentile(samples, 50)
	report.ScanP95MS = percentile(samples, 95)
	report.ScanP99MS = percentile(samples, 99)
	report.ScanMaxMS = percentile(samples, 100)
	return report, nil
}

func elapsedMS(start time.Time) float64 {
	return float64(time.Since(start).Microseconds()) / 1000
}

func writeFingerprintPair(hash hash.Hash64, key, value []byte) {
	_, _ = hash.Write(key)
	_, _ = hash.Write([]byte{':'})
	_, _ = hash.Write(value)
	_, _ = hash.Write([]byte{'\n'})
}

func scanOrdered(
	engine *rangeconverge.Engine,
	fingerprint hash.Hash64,
) (int, int64, int64, error) {
	count := 0
	var orderErrors, duplicateKeys int64
	var previous []byte
	err := engine.ScanStream(
		rangeconverge.ScanOptions{},
		func(row rangeconverge.ScanRow) error {
			if previous != nil {
				comparison := bytes.Compare(previous, row.Key)
				if comparison == 0 {
					atomic.AddInt64(&duplicateKeys, 1)
				} else if comparison > 0 {
					atomic.AddInt64(&orderErrors, 1)
				}
			}
			previous = append(previous[:0], row.Key...)
			if fingerprint != nil {
				writeFingerprintPair(fingerprint, row.Key, row.Value)
			}
			count++
			return nil
		},
	)
	return count, orderErrors, duplicateKeys, err
}
