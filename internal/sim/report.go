package sim

import (
	"fmt"
	"strings"
	"time"

	"github.com/lsafjasf/20261210/internal/lease"
)

// Check is one evaluated SLO assertion.
type Check struct {
	Name   string
	Target string
	Actual string
	OK     bool
}

// BurstReport verifies the token-bucket burst shaping behavior.
type BurstReport struct {
	Rate             float64
	Burst            float64
	BurstAllowed     int
	BurstDenied      int
	RefillAllowed    int
	RefillDenied     int
	SustainedAllowed int
	OK               bool
	Detail           string
}

// Report is the full verification result.
type Report struct {
	Opt Options

	WaveWall        time.Duration
	HalfCloseWall   time.Duration
	ReconnectWall   time.Duration
	IdleReclaimWall time.Duration
	FillWall        time.Duration
	TotalWall       time.Duration

	ConnectAttempts int64
	ConnectFailures int64
	WaveLatency     lease.Snapshot
	FillLatency     lease.Snapshot
	ReclaimLatency  lease.Snapshot
	FillFailures    int64
	IdleReclaimed   int

	AcquiredEvents int64
	ReclaimEvents  int64
	ByReason       map[lease.Reason]int64

	ErroneousReclaims int64
	DanglingLeases    int64
	FenceRejected     int64
	SLAExceeded       int64
	StaleProbesRun    int64

	HealthyChecked      int
	HealthyAlive        int
	ConnCloseMismatches int64
	ReconnectErrors     int64
	StaleProbeFailures  int64
	IdleReclaimTimeout  bool
	IndexError          error
	CloseError          error
	PhaseErrors         []string
	Violations          []string

	Burst  *BurstReport
	Checks []Check
	Pass   bool
}

// WaveSuccessRate returns the primary 100k wave success ratio.
func (r *Report) WaveSuccessRate() float64 {
	if r.ConnectAttempts == 0 {
		return 0
	}
	return float64(r.ConnectAttempts-r.ConnectFailures) / float64(r.ConnectAttempts)
}

func (r *Report) addCheck(name, target, actual string, ok bool) {
	r.Checks = append(r.Checks, Check{Name: name, Target: target, Actual: actual, OK: ok})
}

// Evaluate fills Checks and Pass against the requirement SLOs.
func (r *Report) Evaluate() {
	rate := r.WaveSuccessRate()
	r.addCheck(
		"十万并发建连成功率",
		fmt.Sprintf(">= %.1f%%", r.Opt.SuccessTarget*100),
		fmt.Sprintf("%.4f%% (%d/%d, failures=%d)", rate*100, r.ConnectAttempts-r.ConnectFailures, r.ConnectAttempts, r.ConnectFailures),
		rate >= r.Opt.SuccessTarget,
	)

	r.addCheck(
		"错误回收次数",
		"0",
		fmt.Sprintf("%d (audit violations=%d)", r.ErroneousReclaims, len(r.Violations)),
		r.ErroneousReclaims == 0 && len(r.Violations) == 0,
	)

	r.addCheck(
		"悬空租约数",
		"0",
		fmt.Sprintf("%d (acquired=%d reclaimed=%d, closeErr=%v)", r.DanglingLeases, r.AcquiredEvents, r.ReclaimEvents, r.CloseError),
		r.DanglingLeases == 0 && r.CloseError == nil,
	)

	maxReclaim := r.ReclaimLatency.Max
	r.addCheck(
		"回收完成时限",
		fmt.Sprintf("max <= %s", r.Opt.ReclaimSLA),
		fmt.Sprintf("max=%s p99=%s, SLA-exceeded=%d, idle-reclaimed=%d/%d, idle-wait=%s",
			maxReclaim, r.ReclaimLatency.P99, r.SLAExceeded, r.IdleReclaimed, r.Opt.Idle, r.IdleReclaimWall),
		maxReclaim <= r.Opt.ReclaimSLA && r.SLAExceeded == 0 && !r.IdleReclaimTimeout &&
			r.IdleReclaimed == r.Opt.Idle,
	)

	r.addCheck(
		"建连 p99 延迟",
		fmt.Sprintf("p99 <= %s", r.Opt.P99Limit),
		fmt.Sprintf("p50=%s p99=%s p999=%s max=%s", r.WaveLatency.P50, r.WaveLatency.P99, r.WaveLatency.P999, r.WaveLatency.Max),
		r.WaveLatency.P99 <= r.Opt.P99Limit,
	)

	r.addCheck(
		"容量再分配(回填建连)",
		"fill failures=0",
		fmt.Sprintf("attempts=%d failures=%d p99=%s", r.Opt.NewFill, r.FillFailures, r.FillLatency.P99),
		r.FillFailures == 0 && r.ReconnectErrors == 0 && r.IndexError == nil,
	)

	r.addCheck(
		"健康长连接不受影响",
		fmt.Sprintf("alive=%d/%d", r.HealthyChecked, r.HealthyChecked),
		fmt.Sprintf("alive=%d checked=%d conn-close-mismatch=%d", r.HealthyAlive, r.HealthyChecked, r.ConnCloseMismatches),
		r.HealthyAlive == r.HealthyChecked && r.ConnCloseMismatches == 0,
	)

	r.addCheck(
		"fence 防误回收探测",
		fmt.Sprintf("all %d stale callbacks rejected", r.StaleProbesRun),
		fmt.Sprintf("probes=%d fenceRejected=%d probeFailures=%d", r.StaleProbesRun, r.FenceRejected, r.StaleProbeFailures),
		r.StaleProbeFailures == 0 && r.FenceRejected >= r.StaleProbesRun && r.StaleProbesRun > 0,
	)

	r.addCheck(
		"场景阶段调用零错误",
		"no unexpected manager errors",
		fmt.Sprintf("phaseErrors=%d reconnectErrors=%d closeMismatch=%d indexErr=%v",
			len(r.PhaseErrors), r.ReconnectErrors, r.ConnCloseMismatches, r.IndexError),
		len(r.PhaseErrors) == 0 && r.ReconnectErrors == 0 && r.ConnCloseMismatches == 0 && r.IndexError == nil,
	)

	if r.Burst != nil {
		r.addCheck(
			"突发建连限速",
			fmt.Sprintf("rate=%.0f/s burst=%.0f", r.Burst.Rate, r.Burst.Burst),
			r.Burst.Detail,
			r.Burst.OK,
		)
	}

	r.Pass = true
	for _, c := range r.Checks {
		if !c.OK {
			r.Pass = false
		}
	}
}

// String renders a human-readable Chinese report.
func (r *Report) String() string {
	var b strings.Builder
	line := strings.Repeat("=", 72)
	b.WriteString(line + "\n")
	b.WriteString("网关连接租约 · 在线回收模式 · 10 万并发验证报告\n")
	b.WriteString(line + "\n")
	fmt.Fprintf(&b, "规模: clients=%d half_close=%d reconnect=%d idle=%d refill=%d\n",
		r.Opt.Clients, r.Opt.HalfClose, r.Opt.Reconnect, r.Opt.Idle, r.Opt.NewFill)
	fmt.Fprintf(&b, "策略: idleTimeout=%s sweep=%s reclaimSLA=%s admissionTimeout=%s\n",
		r.Opt.IdleTimeout, r.Opt.SweepInterval, r.Opt.ReclaimSLA, r.Opt.AdmissionTimeout)
	fmt.Fprintf(&b, "耗时: wave=%s halfClose=%s reconnect=%s idleWait=%s refill=%s total=%s\n",
		r.WaveWall, r.HalfCloseWall, r.ReconnectWall, r.IdleReclaimWall, r.FillWall, r.TotalWall)
	b.WriteString("\n[建连延迟 · 主波浪 100k · 精确分位]\n")
	fmt.Fprintf(&b, "  count=%d min=%s p50=%s p99=%s p999=%s max=%s mean=%s\n",
		r.WaveLatency.Count, r.WaveLatency.Min, r.WaveLatency.P50, r.WaveLatency.P99,
		r.WaveLatency.P999, r.WaveLatency.Max, r.WaveLatency.Mean)
	b.WriteString("\n[回收延迟 · 事件驱动+扫描 · 精确分位]\n")
	fmt.Fprintf(&b, "  count=%d p50=%s p99=%s max=%s mean=%s\n",
		r.ReclaimLatency.Count, r.ReclaimLatency.P50, r.ReclaimLatency.P99,
		r.ReclaimLatency.Max, r.ReclaimLatency.Mean)
	b.WriteString("\n[回收原因分布]\n")
	for _, reason := range []lease.Reason{lease.ReasonHalfClose, lease.ReasonReplaced, lease.ReasonIdle, lease.ReasonClosed, lease.ReasonShutdown} {
		if n := r.ByReason[reason]; n > 0 {
			fmt.Fprintf(&b, "  %-18s %d\n", reason, n)
		}
	}
	fmt.Fprintf(&b, "\n事件: acquired=%d reclaimed=%d fenceRejected=%d slaExceeded=%d\n",
		r.AcquiredEvents, r.ReclaimEvents, r.FenceRejected, r.SLAExceeded)

	b.WriteString("\n[SLO 判定]\n")
	for _, c := range r.Checks {
		mark := "PASS"
		if !c.OK {
			mark = "FAIL"
		}
		fmt.Fprintf(&b, "  [%s] %s\n", mark, c.Name)
		fmt.Fprintf(&b, "         target: %s\n", c.Target)
		fmt.Fprintf(&b, "         actual: %s\n", c.Actual)
	}

	if len(r.Violations) > 0 {
		b.WriteString("\n[审计违规]\n")
		for _, v := range r.Violations {
			b.WriteString("  - " + v + "\n")
		}
	}
	if len(r.PhaseErrors) > 0 {
		b.WriteString("\n[阶段错误]\n")
		for _, e := range r.PhaseErrors {
			b.WriteString("  - " + e + "\n")
		}
	}
	b.WriteString(line + "\n")
	if r.Pass {
		b.WriteString("结论: 全部 SLO 通过 ✅\n")
	} else {
		b.WriteString("结论: 存在未通过项 ❌\n")
	}
	b.WriteString(line + "\n")
	return b.String()
}
