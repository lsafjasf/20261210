package main

import (
	"fmt"
	"strconv"
	"strings"
)

func strconvF(v float64) string {
	return strconv.FormatFloat(v, 'f', 2, 64)
}

func verdictText(r *Report) string {
	var b strings.Builder
	status := "FAIL"
	if r.Pass {
		status = "PASS"
	}
	fmt.Fprintf(&b, "=== SLO verdict: %s ===\n", status)
	fmt.Fprintf(&b, "requests=%d success=%s failures=%d\n",
		r.TotalRequests, pct(r.SuccessRate), r.Failures)
	fmt.Fprintf(&b, "latency p50=%s p95=%s p99=%s p999=%s max=%s\n",
		msF(r.Latency.P50), msF(r.Latency.P95), msF(r.Latency.P99),
		msF(r.Latency.P999), msF(r.Latency.Max))
	fmt.Fprintf(&b, "throughput baseline=%.0f rps compaction=%.0f rps ratio=%s\n",
		r.BaselineRPS, r.CompactionRPS, ratio(r.TputRatio))
	fmt.Fprintf(&b, "rss peak=%d stable_start=%d stable_end=%d growth=%s reclaim=%s\n",
		r.RSSPeakBytes, r.RSSStableStart, r.RSSStableEnd,
		pct(r.RSSStableGrowthPct), pct(r.RSSReclaimPct))
	for _, c := range r.Checks {
		mark := "ok"
		if !c.Pass {
			mark = "XX"
		}
		fmt.Fprintf(&b, "  [%s] %-28s observed=%-10s limit=%s\n",
			mark, c.Name, c.Observed, c.Limit)
	}
	return b.String()
}
