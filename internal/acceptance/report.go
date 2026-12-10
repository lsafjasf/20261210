package acceptance

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

const UID = "4-0081"

type Parameters struct {
	ChaosDurationMS int    `json:"chaos_duration_ms"`
	ChaosKeys       int    `json:"chaos_keys"`
	ChaosTrials     int    `json:"chaos_trials"`
	DataDir         string `json:"data_dir"`
	MemoryLimitMib  int    `json:"memory_limit_mib"`
	Records         int    `json:"records"`
	ScanRuns        int    `json:"scan_runs"`
	ValueSizeBytes  int    `json:"value_size_bytes"`
}

type ConvergenceReport struct {
	Trials             int      `json:"trials"`
	Scans              int64    `json:"scans"`
	Restarts           int64    `json:"restarts"`
	Compactions        int64    `json:"compactions"`
	Writes             int64    `json:"writes"`
	VisibilityErrors   int64    `json:"visibility_errors"`
	DuplicateKeys      int64    `json:"duplicate_keys"`
	ClosedScanRetries  int64    `json:"closed_scan_retries"`
	RecoveryMismatches int64    `json:"recovery_mismatches"`
	TrialFailures      []string `json:"trial_failures"`
}

type PerformanceReport struct {
	Records                      int       `json:"records"`
	ValueSizeBytes               int       `json:"value_size_bytes"`
	LoadElapsedMS                float64   `json:"load_elapsed_ms"`
	InitialCompactionMS          float64   `json:"initial_compaction_ms"`
	FullScanElapsedMS            float64   `json:"full_scan_elapsed_ms"`
	FullScanRecords              int       `json:"full_scan_records"`
	BaselineFingerprint          string    `json:"baseline_fingerprint"`
	DeleteStartIndex             int       `json:"delete_start_index"`
	DeleteEndIndex               int       `json:"delete_end_index"`
	PostDeleteExpectedCount      int       `json:"post_delete_expected_count"`
	PostDeleteFingerprint        string    `json:"post_delete_fingerprint"`
	ExpectedSurvivingFingerprint string    `json:"expected_surviving_fingerprint"`
	FingerprintMatch             bool      `json:"fingerprint_match"`
	ScanRuns                     int       `json:"scan_runs"`
	ScanP50MS                    float64   `json:"scan_p50_ms"`
	ScanP95MS                    float64   `json:"scan_p95_ms"`
	ScanP99MS                    float64   `json:"scan_p99_ms"`
	ScanMaxMS                    float64   `json:"scan_max_ms"`
	LatencySamplesMS             []float64 `json:"latency_samples_ms"`
	ConcurrentCompactions        int       `json:"concurrent_compactions"`
	OrderErrors                  int64     `json:"order_errors"`
	DuplicateKeys                int64     `json:"duplicate_keys"`
}

type MemoryReport struct {
	LimitMib      int     `json:"limit_mib"`
	PeakRSSKib    int64   `json:"peak_rss_kib"`
	PeakRSSMib    float64 `json:"peak_rss_mib"`
	CurrentRSSKib int64   `json:"current_rss_kib"`
	WithinLimit   bool    `json:"within_limit"`
}

type CompactionDelayReport struct {
	DeferralLimitMS       int  `json:"deferral_limit_ms"`
	DueAt9m59             bool `json:"due_at_9m59"`
	DueAt10m              bool `json:"due_at_10m"`
	MinimumTableGateWorks bool `json:"minimum_table_gate_works"`
}

type Thresholds struct {
	CompactionDelayMaxMS int     `json:"compaction_delay_max_ms"`
	DuplicateKeysMax     int     `json:"duplicate_keys_max"`
	FullScanMaxMS        float64 `json:"full_scan_max_ms"`
	MemoryLimitMib       int     `json:"memory_limit_mib"`
	ScanP99MaxMS         float64 `json:"scan_p99_max_ms"`
	VisibilityErrorsMax  int     `json:"visibility_errors_max"`
}

type Checks struct {
	CompactionCanDefer10Minutes      bool `json:"compaction_can_defer_10_minutes"`
	InterleavedScanRestartCompaction bool `json:"interleaved_scan_restart_compaction"`
	MemoryWithin512Mib               bool `json:"memory_within_512_mib"`
	MillionKeyScanWithin2Minutes     bool `json:"million_key_scan_within_2_minutes"`
	PostDeleteFingerprintMatches     bool `json:"post_delete_fingerprint_matches"`
	RestartRecoveryMatchesOracle     bool `json:"restart_recovery_matches_oracle"`
	SingleScanP99Within300MS         bool `json:"single_scan_p99_within_300_ms"`
	ZeroDuplicateKeys                bool `json:"zero_duplicate_keys"`
	ZeroVisibilityErrors             bool `json:"zero_visibility_errors"`
}

type Report struct {
	UID              string                `json:"uid"`
	GeneratedAtEpoch float64               `json:"generated_at_epoch"`
	GeneratedAtCST   string                `json:"generated_at_cst"`
	Quick            bool                  `json:"quick"`
	Parameters       Parameters            `json:"parameters"`
	Convergence      ConvergenceReport     `json:"convergence"`
	Performance      PerformanceReport     `json:"performance"`
	Memory           MemoryReport          `json:"memory"`
	CompactionDelay  CompactionDelayReport `json:"compaction_delay"`
	Thresholds       Thresholds            `json:"thresholds"`
	Checks           Checks                `json:"checks"`
	Passed           bool                  `json:"passed"`
}

func cstNow() time.Time {
	return time.Now().In(time.FixedZone("CST", 8*60*60))
}

func percentile(samples []float64, percent float64) float64 {
	if len(samples) == 0 {
		return 0
	}
	ordered := append([]float64(nil), samples...)
	sort.Float64s(ordered)
	if len(ordered) == 1 {
		return ordered[0]
	}
	target := float64(len(ordered)-1) * percent / 100
	lower := int(target)
	upper := lower + 1
	if upper >= len(ordered) {
		return ordered[len(ordered)-1]
	}
	fraction := target - float64(lower)
	return ordered[lower]*(1-fraction) + ordered[upper]*fraction
}

func fingerprintBytes(parts ...[]byte) string {
	hash := fnv.New64a()
	for _, part := range parts {
		_, _ = hash.Write(part)
		_, _ = hash.Write([]byte{0})
	}
	return fmt.Sprintf("%016x", hash.Sum64())
}

func fingerprintPairs(keys [][]byte, values [][]byte) string {
	hash := fnv.New64a()
	for i := range keys {
		_, _ = hash.Write(keys[i])
		_, _ = hash.Write([]byte{':'})
		_, _ = hash.Write(values[i])
		_, _ = hash.Write([]byte{'\n'})
	}
	return fmt.Sprintf("%016x", hash.Sum64())
}

func parseRSSKib() int64 {
	return parseStatusKib("VmRSS:")
}

func parsePeakRSSKib() int64 {
	return parseStatusKib("VmHWM:")
}

func parseStatusKib(field string) int64 {
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, field) {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				value, _ := strconv.ParseInt(fields[1], 10, 64)
				return value
			}
		}
	}
	return 0
}

func WriteReport(path string, report *Report) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
