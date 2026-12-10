package acceptance

import (
	"fmt"
	"os"
	"runtime/debug"
	"time"

	"rangeconverge"
)

func ParametersForMode(quick bool, dataDir string) Parameters {
	if quick {
		return Parameters{
			ChaosDurationMS: 120,
			ChaosKeys:       1200,
			ChaosTrials:     2,
			DataDir:         dataDir,
			MemoryLimitMib:  512,
			Records:         100000,
			ScanRuns:        21,
			ValueSizeBytes:  32,
		}
	}
	return Parameters{
		ChaosDurationMS: 250,
		ChaosKeys:       4000,
		ChaosTrials:     6,
		DataDir:         dataDir,
		MemoryLimitMib:  512,
		Records:         1000000,
		ScanRuns:        101,
		ValueSizeBytes:  64,
	}
}

func Run(cfg Parameters, outputPath string) (*Report, error) {
	debug.SetMemoryLimit(int64(cfg.MemoryLimitMib) * 1024 * 1024)
	if err := os.RemoveAll(cfg.DataDir); err != nil {
		return nil, fmt.Errorf("reset data directory: %w", err)
	}
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, err
	}

	memoryMonitor := StartMemoryMonitor()
	convergence := RunChaos(cfg)
	performance, err := RunPerformance(cfg)
	if err != nil {
		memory := memoryMonitor.Stop(cfg.MemoryLimitMib)
		_ = WriteReport(outputPath, &Report{Parameters: cfg, Memory: memory})
		return nil, err
	}
	memory := memoryMonitor.Stop(cfg.MemoryLimitMib)

	base := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	delayPolicy := rangeconverge.NewCompactionDelayPolicy(10*time.Minute, 2)
	delayPolicy.Now = func() time.Time {
		return base.Add(9*time.Minute + 59*time.Second)
	}
	dueAt9m59 := delayPolicy.Due(base, 2)
	delayPolicy.Now = func() time.Time { return base.Add(10 * time.Minute) }
	dueAt10m := delayPolicy.Due(base, 2)
	gateWorks := delayPolicy.TableGateWorks(2) && !delayPolicy.TableGateWorks(1)
	delay := CompactionDelayReport{
		DeferralLimitMS:       600000,
		DueAt9m59:             dueAt9m59,
		DueAt10m:              dueAt10m,
		MinimumTableGateWorks: gateWorks,
	}

	thresholds := Thresholds{
		CompactionDelayMaxMS: 600000,
		DuplicateKeysMax:     0,
		FullScanMaxMS:        120000,
		MemoryLimitMib:       512,
		ScanP99MaxMS:         300,
		VisibilityErrorsMax:  0,
	}
	checks := Checks{
		CompactionCanDefer10Minutes: !dueAt9m59 && dueAt10m && gateWorks,
		InterleavedScanRestartCompaction: convergence.Trials == cfg.ChaosTrials &&
			convergence.Scans > 0 &&
			convergence.Restarts > 0 &&
			convergence.Compactions > 0,
		MemoryWithin512Mib:           memory.WithinLimit,
		MillionKeyScanWithin2Minutes: performance.FullScanElapsedMS <= thresholds.FullScanMaxMS,
		PostDeleteFingerprintMatches: performance.FingerprintMatch,
		RestartRecoveryMatchesOracle: convergence.RecoveryMismatches == 0 &&
			len(convergence.TrialFailures) == 0,
		SingleScanP99Within300MS: performance.ScanP99MS <= thresholds.ScanP99MaxMS,
		ZeroDuplicateKeys: convergence.DuplicateKeys == 0 &&
			performance.DuplicateKeys == 0,
		ZeroVisibilityErrors: convergence.VisibilityErrors == 0,
	}
	passed := checks == Checks{
		CompactionCanDefer10Minutes:      true,
		InterleavedScanRestartCompaction: true,
		MemoryWithin512Mib:               true,
		MillionKeyScanWithin2Minutes:     true,
		PostDeleteFingerprintMatches:     true,
		RestartRecoveryMatchesOracle:     true,
		SingleScanP99Within300MS:         true,
		ZeroDuplicateKeys:                true,
		ZeroVisibilityErrors:             true,
	}

	now := cstNow()
	report := &Report{
		UID:              UID,
		GeneratedAtEpoch: float64(time.Now().UnixNano()) / 1e9,
		GeneratedAtCST:   now.Format("2006-01-02 15:04:05 MST"),
		Quick:            cfg.Records < 1_000_000,
		Parameters:       cfg,
		Convergence:      convergence,
		Performance:      performance,
		Memory:           memory,
		CompactionDelay:  delay,
		Thresholds:       thresholds,
		Checks:           checks,
		Passed:           passed,
	}
	if err := WriteReport(outputPath, report); err != nil {
		return nil, err
	}
	PrintSummary(outputPath, report)
	return report, nil
}

func PrintSummary(outputPath string, report *Report) {
	c := report.Convergence
	p := report.Performance
	m := report.Memory
	d := report.CompactionDelay
	fmt.Printf("Wrote %s\n", outputPath)
	fmt.Printf(
		"Convergence: trials=%d scans=%d restarts=%d compactions=%d errors(visibility=%d duplicate=%d recovery=%d)\n",
		c.Trials, c.Scans, c.Restarts, c.Compactions,
		c.VisibilityErrors, c.DuplicateKeys, c.RecoveryMismatches,
	)
	fmt.Printf(
		"Full scan: %d records in %.2f ms (limit %.0f ms); fingerprint match=%t\n",
		p.FullScanRecords, p.FullScanElapsedMS,
		report.Thresholds.FullScanMaxMS, p.FingerprintMatch,
	)
	fmt.Printf(
		"Delete scans: count=%d fingerprint=%t; p50=%.3f ms p95=%.3f ms p99=%.3f ms max=%.3f ms (limit %.0f ms)\n",
		p.PostDeleteExpectedCount, p.FingerprintMatch, p.ScanP50MS, p.ScanP95MS,
		p.ScanP99MS, p.ScanMaxMS, report.Thresholds.ScanP99MaxMS,
	)
	fmt.Printf(
		"Memory: peak RSS %.1f MiB (limit %d MiB, within=%t); delay gate 9m59=%t 10m=%t\n",
		m.PeakRSSMib, m.LimitMib, m.WithinLimit, d.DueAt9m59, d.DueAt10m,
	)
	if report.Passed {
		fmt.Println("ACCEPTANCE PASSED")
	} else {
		fmt.Println("ACCEPTANCE FAILED")
	}
}
