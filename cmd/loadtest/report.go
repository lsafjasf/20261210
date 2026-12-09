package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"time"

	"worksetcache/internal/metrics"
)

type PhaseResult struct {
	Name            string  `json:"name"`
	DurationSeconds float64 `json:"duration_seconds"`
	RPS             float64 `json:"rps"`
	Total           int64   `json:"total_requests"`
}

type CheckResult struct {
	Name     string  `json:"name"`
	Observed string  `json:"observed"`
	Limit    string  `json:"limit"`
	Pass     bool    `json:"pass"`
	Value    float64 `json:"value"`
}

type Report struct {
	StartedAt string `json:"started_at"`
	Pass      bool   `json:"pass"`

	Config Config `json:"config"`

	TotalRequests    int64          `json:"total_requests"`
	SuccessRate      float64        `json:"success_rate_pct"`
	Failures         int64          `json:"failures"`
	TransientRetries int64          `json:"transient_retries"`
	ErrorKinds       map[string]int `json:"error_kinds,omitempty"`

	Latency metrics.Snapshot `json:"latency"`

	BaselineRPS   float64 `json:"baseline_rps"`
	CompactionRPS float64 `json:"compaction_rps"`
	TputRatio     float64 `json:"compaction_to_baseline_ratio"`

	RSSPeakBytes       int64   `json:"rss_peak_bytes"`
	RSSStableStart     int64   `json:"rss_stable_start_bytes"`
	RSSStableEnd       int64   `json:"rss_stable_end_bytes"`
	RSSStableGrowthPct float64 `json:"rss_stable_growth_pct"`
	RSSReclaimPct      float64 `json:"rss_reclaim_from_peak_pct"`

	ToggleRequestsBefore int64 `json:"toggle_requests_before"`

	Samples []RSSSample   `json:"rss_samples"`
	Checks  []CheckResult `json:"checks"`
}

func (d *driver) fillFromDriver(r *Report) {
	r.TotalRequests = d.ok.Load() + d.failed.Load()
	r.Failures = d.failed.Load()
	r.TransientRetries = d.retries.Load()
	r.ErrorKinds = d.errorSummary()
	if r.TotalRequests > 0 {
		r.SuccessRate = float64(d.ok.Load()) / float64(r.TotalRequests) * 100
	}
	r.Latency = d.latency.Snapshot()
	r.Samples = d.sampler.samples()

	var peak int64
	var stableStart, stableEnd int64
	for i, sm := range r.Samples {
		if sm.RSSBytes > peak {
			peak = sm.RSSBytes
		}
		if sm.Phase == "stable" {
			if stableStart == 0 {
				stableStart = sm.RSSBytes
			}
			stableEnd = sm.RSSBytes
		}
		_ = i
	}
	r.RSSPeakBytes = peak
	r.RSSStableStart = stableStart
	r.RSSStableEnd = stableEnd
	if stableStart > 0 {
		r.RSSStableGrowthPct = float64(stableEnd-stableStart) / float64(stableStart) * 100
	}
	if peak > 0 && stableEnd > 0 {
		r.RSSReclaimPct = float64(peak-stableEnd) / float64(peak) * 100
	}
	if r.BaselineRPS > 0 {
		r.TputRatio = r.CompactionRPS / r.BaselineRPS
	}
}

func (r *Report) evaluate(cfg Config) {
	r.Checks = append(r.Checks,
		CheckResult{
			Name: "success_rate", Observed: pct(r.SuccessRate),
			Limit: pct(cfg.MinSuccess), Value: r.SuccessRate,
			Pass: r.SuccessRate >= cfg.MinSuccess,
		},
		CheckResult{
			Name: "p99_latency_ms", Observed: msF(r.Latency.P99),
			Limit: msF(time.Duration(cfg.MinP99Ms * float64(time.Millisecond))),
			Value: float64(r.Latency.P99) / float64(time.Millisecond),
			Pass:  r.Latency.P99 < time.Duration(cfg.MinP99Ms*float64(time.Millisecond)),
		},
		CheckResult{
			Name: "rss_stable_growth_pct", Observed: pct(r.RSSStableGrowthPct),
			Limit: pct(cfg.RSSGrowthPct), Value: r.RSSStableGrowthPct,
			Pass: r.RSSStableGrowthPct <= cfg.RSSGrowthPct,
		},
		CheckResult{
			Name: "compaction_throughput_ratio", Observed: ratio(r.TputRatio),
			Limit: ratio(cfg.MinTputRatio), Value: r.TputRatio,
			Pass: r.TputRatio >= cfg.MinTputRatio,
		},
		CheckResult{
			Name: "rss_reclaim_from_peak", Observed: pct(r.RSSReclaimPct),
			Limit: ">25% (working set fell to 10% size)",
			Value: r.RSSReclaimPct, Pass: r.RSSReclaimPct >= 25.0,
		},
	)
	r.Pass = true
	for _, c := range r.Checks {
		if !c.Pass {
			r.Pass = false
		}
	}
}

func pct(v float64) string   { return f2(v) + "%" }
func ratio(v float64) string { return f2(v) }

func msF(d time.Duration) string {
	return f2(float64(d)/float64(time.Millisecond)) + "ms"
}

func f2(v float64) string {
	return strconvF(v)
}

func writeReport(path string, r *Report) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o644)
}
