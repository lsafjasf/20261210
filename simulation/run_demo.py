"""Demo: mixed-load scenario validating all four business SLOs.

Scenario: two simulated hours. Foreground baseline is 200 req/s; a
pressure spike of 325 req/s hits for 20 minutes in each hour. Background
and low-priority workloads run continuously.
"""

from __future__ import annotations

from .engine import Simulation

BASELINE_RPS = 200.0
SPIKE_RPS = 325.0


def arrival_profile(t_s: float) -> float:
    in_hour = t_s % 3600.0
    if 600.0 <= in_hour < 1800.0:
        return SPIKE_RPS
    return BASELINE_RPS


def evaluate(records, sim: Simulation) -> dict:
    slo = sim.slo
    offered = sum(r.fg_offered for r in records)
    served = sum(r.fg_served for r in records)
    fg_ratio = served / offered if offered else 1.0
    worst_p99 = max(r.fg_p99_ms for r in records)
    max_total = max(r.fg_share + r.bg_share + r.lp_share for r in records)

    bg_baseline_hourly = sim.bg.rate_per_share * 0.5 * 3600.0
    hours = int(records[-1].t_s // 3600) + 1
    hourly_bg = []
    for hour in range(hours):
        lo, hi = hour * 3600.0, (hour + 1) * 3600.0
        done = sum(r.bg_progress for r in records if lo <= r.t_s < hi)
        hourly_bg.append(done / bg_baseline_hourly)

    ok = (
        fg_ratio >= slo.fg_throughput_floor
        and worst_p99 <= slo.fg_p99_limit_ms
        and all(x >= slo.bg_hourly_progress_floor for x in hourly_bg)
        and max_total <= slo.total_cpu_cap + 1e-9
    )
    return {
        "fg_throughput_ratio": fg_ratio,
        "fg_p99_worst_ms": worst_p99,
        "bg_hourly_ratios": hourly_bg,
        "max_total_cpu": max_total,
        "ok": ok,
    }


def main() -> None:
    sim = Simulation()
    records = sim.run(duration_s=7200.0, arrival_profile=arrival_profile)
    report = evaluate(records, sim)

    print("=== CPU budget reallocation demo (2 simulated hours) ===")
    print(f"fg throughput ratio : {report['fg_throughput_ratio']:.3f}  (>= 0.90)")
    print(f"fg worst p99        : {report['fg_p99_worst_ms']:.1f} ms  (<= 200)")
    for i, ratio in enumerate(report["bg_hourly_ratios"]):
        print(f"bg hour {i} progress  : {ratio:.3f} of baseline  (>= 0.60)")
    print(f"max total CPU       : {report['max_total_cpu']:.3f}  (<= 0.85)")
    print(f"max lp queue depth  : {max(r.lp_queue_depth for r in records)}")
    print("RESULT:", "ALL SLOs MET" if report["ok"] else "SLO VIOLATION")


if __name__ == "__main__":
    main()
