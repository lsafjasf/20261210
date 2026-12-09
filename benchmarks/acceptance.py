"""Acceptance runner for the per-stream RLE budget mode.

Exit code is zero only when every stated criterion passes:

* legal-stream restoration rate == 100%
* budget-violation identification rate == 100%
* peak probe RSS <= 128 MiB for a 120 MiB decoded stream
* budget decode best time / unbudgeted baseline best time <= 1.4
* every measured 120 MiB single-stream decode finishes within 500 ms
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import subprocess
import sys
import time
from pathlib import Path

BENCH_DIR = Path(__file__).resolve().parent
REPO_ROOT = BENCH_DIR.parent
for path in (str(REPO_ROOT), str(BENCH_DIR)):
    if path not in sys.path:
        sys.path.insert(0, path)

from campaign import run_campaign  # noqa: E402
from rlebudget import (  # noqa: E402
    BudgetExceededError,
    StreamBudget,
    decode_rle,
    decode_rle_to_sink,
)
from slo import baseline_decode, build_repetitive_wire, time_runner  # noqa: E402

MEMORY_LIMIT_MIB = 128.0
TIME_RATIO_LIMIT = 1.4
SINGLE_STREAM_LIMIT_MS = 500.0


def run_memory_probe(output_mib: int) -> dict[str, object]:
    env = os.environ.copy()
    env["TMPDIR"] = str(REPO_ROOT / ".tmp")
    (REPO_ROOT / ".tmp").mkdir(exist_ok=True)
    completed = subprocess.run(
        [sys.executable, str(BENCH_DIR / "slo.py"), "--memory-probe",
         "--output-mib", str(output_mib)],
        cwd=str(REPO_ROOT),
        env=env,
        text=True,
        capture_output=True,
        timeout=10,
        check=False,
    )
    if completed.returncode != 0:
        raise RuntimeError(f"memory probe failed: {completed.stderr.strip()}")
    return json.loads(completed.stdout)


def benchmark_timings(output_mib: int, repeats: int) -> dict[str, object]:
    output_bytes = output_mib * 1024 * 1024
    wire = build_repetitive_wire(output_bytes)
    budget = StreamBudget(max_expansion_ratio=128, max_terminator_length=16)

    baseline_times: list[float] = []
    budget_times: list[float] = []
    baseline_output = budget_output = 0
    for round_index in range(repeats):
        if round_index % 2 == 0:
            base_best, base_round, baseline_output = time_runner(
                baseline_decode, wire, 1
            )
            budget_best, budget_round, budget_output = time_runner(
                    lambda w, sink: decode_rle_to_sink(w, sink, budget),
                wire,
                1,
            )
        else:
            budget_best, budget_round, budget_output = time_runner(
                    lambda w, sink: decode_rle_to_sink(w, sink, budget),
                wire,
                1,
            )
            base_best, base_round, baseline_output = time_runner(
                baseline_decode, wire, 1
            )
        baseline_times.extend(base_round)
        budget_times.extend(budget_round)

    baseline_best = min(baseline_times)
    budget_best = min(budget_times)
    max_budget_ms = max(budget_times)
    return {
        "output_mib": output_mib,
        "output_bytes": output_bytes,
        "wire_bytes": len(wire),
        "repeats": repeats,
        "baseline_times_ms": baseline_times,
        "budget_times_ms": budget_times,
        "baseline_best_ms": baseline_best,
        "budget_best_ms": budget_best,
        "budget_max_ms": max_budget_ms,
        "time_ratio_best": budget_best / baseline_best,
        "baseline_output_bytes": baseline_output,
        "budget_output_bytes": budget_output,
    }


def evaluate(args: argparse.Namespace) -> dict[str, object]:
    campaign = run_campaign(args.legal_trials, args.violation_trials)
    timings = benchmark_timings(args.output_mib, args.repeats)
    memory = run_memory_probe(args.output_mib)

    max_single_ms = max(float(timings["budget_max_ms"]), float(memory["decode_ms"]))
    flood_size = 16 * 1024 * 1024
    flood_wire = b"\x00" * flood_size
    flood_started = time.perf_counter()
    flood_error: BudgetExceededError | None = None
    try:
        decode_rle(flood_wire, StreamBudget(max_expansion_ratio=None,
                                           max_terminator_length=8))
    except BudgetExceededError as error:
        flood_error = error
    flood_ms = (time.perf_counter() - flood_started) * 1000.0
    flood_ok = (
        flood_error is not None
        and flood_error.reason == "terminator_length"
        and flood_error.actual == 9
        and flood_ms <= SINGLE_STREAM_LIMIT_MS
    )
    memory_limit = float(args.memory_limit_mib)
    time_ratio_limit = float(args.time_ratio_limit)
    single_limit_ms = float(args.single_stream_limit_ms)
    gates = {
        "legal_restoration_100_percent": campaign["legal_rate"] == 1.0,
        "budget_violation_identification_100_percent": campaign["violation_rate"] == 1.0,
        "peak_memory_within_limit": float(memory["peak_rss_mib"]) <= memory_limit,
        "budget_time_ratio_within_limit": float(timings["time_ratio_best"]) <= time_ratio_limit,
        "single_stream_within_limit": max_single_ms <= single_limit_ms,
        "terminator_flood_early_rejection": flood_ok,
        "scale_output_exact": timings["budget_output_bytes"] == args.output_mib * 1024 * 1024
        and bool(memory["restored_exactly"]),
    }
    report = {
        "generated_at_unix": time.time(),
        "environment": {
            "python": sys.version.split()[0],
            "platform": platform.platform(),
            "cpu_count": os.cpu_count(),
        },
        "criteria": {
            "memory_limit_mib": memory_limit,
            "time_ratio_limit": time_ratio_limit,
            "single_stream_limit_ms": single_limit_ms,
        },
        "campaign": campaign,
        "timings": timings,
        "memory_probe": memory,
        "terminator_flood": {
            "flood_bytes": flood_size,
            "limit": 8,
            "crossed_markers": 9,
            "decode_ms": flood_ms,
            "detected": flood_error is not None,
            "reason": flood_error.reason if flood_error else None,
            "passed": flood_ok,
        },
        "max_single_stream_ms": max_single_ms,
        "gates": gates,
        "passed": all(gates.values()),
    }
    return report


def print_report(report: dict[str, object]) -> None:
    campaign = report["campaign"]  # type: ignore[index]
    timings = report["timings"]  # type: ignore[index]
    memory = report["memory_probe"]  # type: ignore[index]
    gates = report["gates"]  # type: ignore[index]
    criteria = report["criteria"]  # type: ignore[index]
    flood = report["terminator_flood"]  # type: ignore[index]
    print("=" * 72)
    print("rlebudget per-stream budget acceptance report")
    print("=" * 72)
    print(f"legal restoration   : {campaign['legal_restored']}/{campaign['legal_trials']} "
          f"({campaign['legal_rate']:.2%})")
    print(f"budget detection    : {campaign['violations_detected']}/{campaign['violation_trials']} "
          f"({campaign['violation_rate']:.2%}) {campaign['reason_counts']}")
    print(f"scale workload       : {timings['output_mib']} MiB decoded from "
          f"{timings['wire_bytes']:,} encoded bytes")
    print(f"baseline best        : {timings['baseline_best_ms']:.2f} ms")
    print(f"budget best          : {timings['budget_best_ms']:.2f} ms")
    print(f"time ratio           : {timings['time_ratio_best']:.3f}x "
          f"(limit <= {criteria['time_ratio_limit']:g}x)")
    print(f"budget max single    : {timings['budget_max_ms']:.2f} ms; probe "
          f"{memory['decode_ms']:.2f} ms; overall max {report['max_single_stream_ms']:.2f} ms "
          f"(limit {criteria['single_stream_limit_ms']:g} ms)")
    print(f"peak RSS             : {memory['peak_rss_mib']:.2f} MiB "
          f"(limit {criteria['memory_limit_mib']:g} MiB)")
    print(f"terminator flood     : {flood['flood_bytes'] / 1024 / 1024:.0f} MiB input, "
          f"rejected at {flood['crossed_markers']} markers in {flood['decode_ms']:.2f} ms")
    print("-" * 72)
    for name, passed in gates.items():
        print(f"[{'PASS' if passed else 'FAIL'}] {name}")
    print("=" * 72)
    print("ACCEPTANCE", "PASSED" if report["passed"] else "FAILED")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--legal-trials", type=int, default=100)
    parser.add_argument("--violation-trials", type=int, default=100)
    parser.add_argument("--output-mib", type=int, default=120)
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--report", type=Path)
    parser.add_argument("--memory-limit-mib", type=float, default=MEMORY_LIMIT_MIB)
    parser.add_argument("--time-ratio-limit", type=float, default=TIME_RATIO_LIMIT)
    parser.add_argument("--single-stream-limit-ms", type=float, default=SINGLE_STREAM_LIMIT_MS)
    args = parser.parse_args(argv)
    report = evaluate(args)
    print_report(report)
    if args.report is not None:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
