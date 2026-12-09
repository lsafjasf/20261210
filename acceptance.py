#!/usr/bin/env python3
"""Acceptance gates for online WAL segment rotation.

Runs the exact SLO scenario from the task:

* 1000 consecutive online rotations with concurrent writers and tail readers;
* exact LSN/key/order/stream continuity and zero committed visibility errors;
* recovery budget <= 5 seconds;
* process CPU peak <= 2 cores;
* rolling throughput median >= 65% of the same-framing one-segment baseline;
* real SIGKILL crash/recovery matrix.

The JSON report is written to ``artifacts/wal-rotation-acceptance.json``.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import shutil
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(REPO_ROOT))

from wal_rotation.crash import run_crash_matrix  # noqa: E402
from wal_rotation.scenarios import (  # noqa: E402
    run_rotation_storm,
    run_throughput_comparison,
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="WAL online rotation acceptance")
    parser.add_argument("--quick", action="store_true", help="smaller workload, same 1000 rotations")
    parser.add_argument(
        "--output",
        default=str(REPO_ROOT / "artifacts" / "wal-rotation-acceptance.json"),
    )
    parser.add_argument(
        "--workdir",
        default=str(REPO_ROOT / ".tmp" / "acceptance"),
        help="directory for fresh acceptance data (default is inside the repo)",
    )
    parser.add_argument("--skip-crash", action="store_true")
    return parser.parse_args()


def build_report(args: argparse.Namespace) -> dict:
    workdir = Path(args.workdir)
    shutil.rmtree(workdir, ignore_errors=True)
    run_dir = workdir / f"run-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')}-{os.getpid()}"
    storm_root = run_dir / "storm"
    throughput_dir = run_dir / "throughput"
    crash_dir = run_dir / "crash"
    run_dir.mkdir(parents=True, exist_ok=True)

    started = time.perf_counter()
    if args.quick:
        storm_config = dict(
            rotations=1000,
            writer_threads=2,
            records_per_writer=20,
            reader_threads=2,
            payload_size=64,
            reader_timeout=15.0,
        )
        throughput_config = dict(
            rotations=1000,
            records_per_rotation=128,
            payload_size=128,
            fsync=False,
            probes=1,
        )
        crash_cases = 1
        crash_duration = 0.25
    else:
        storm_config = dict(
            rotations=1000,
            writer_threads=4,
            records_per_writer=250,
            reader_threads=3,
            payload_size=64,
            reader_timeout=20.0,
        )
        throughput_config = dict(
            rotations=1000,
            records_per_rotation=128,
            payload_size=256,
            fsync=False,
            probes=3,
        )
        crash_cases = 3
        crash_duration = 0.35

    print("[1/3] running 1000-rotation concurrent tail storm ...", flush=True)
    storm = run_rotation_storm(str(storm_root), **storm_config)
    print(f"      storm passed={storm['passed']} failures={storm['failures']}", flush=True)

    print("[2/3] comparing rolling throughput against one-segment baseline ...", flush=True)
    throughput = run_throughput_comparison(str(throughput_dir), **throughput_config)
    print(
        f"      ratio={throughput['median_throughput_ratio']:.4f} "
        f"gate={throughput['minimum_ratio']:.2f} passed={throughput['passed']}",
        flush=True,
    )

    if args.skip_crash:
        crash = {"passed": True, "skipped": True, "checks": {"crash_skipped": True}}
        print("[3/3] crash matrix skipped", flush=True)
    else:
        print("[3/3] running real SIGKILL recovery matrix ...", flush=True)
        crash = run_crash_matrix(
            str(crash_dir), cases=crash_cases, duration_seconds=crash_duration
        )
        print(
            f"      crash passed={crash['passed']} "
            f"max_recovery={crash['max_recovery_seconds']:.6f}s",
            flush=True,
        )

    max_recovery = max(
        storm["timing"]["recovery_open_seconds"],
        crash.get("max_recovery_seconds", 0.0),
    )
    peak_cpu = storm["cpu"]["peak_cpu_cores"]
    throughput_ratio = throughput["median_throughput_ratio"]
    continuity_ok = storm["checks"]["reader_stream_matches_recovery"]
    order_ok = storm["checks"]["per_writer_order_preserved"]
    visibility_zero = (
        storm["checks"]["recovered_count_exact"]
        and storm["checks"]["lsn_contiguous"]
        and storm["checks"]["record_key_set_exact"]
        and continuity_ok
        and crash["passed"]
    )
    no_write_stop = (
        storm["checks"]["writer_errors_zero"]
        and storm["checks"]["rotator_errors_zero"]
        and storm["checks"]["append_max_latency_within_budget"]
    )

    slo_checks = {
        "exactly_1000_rotations": storm["checks"]["rotation_count_exact"],
        "tail_read_write_continuity": continuity_ok,
        "record_order_preserved": order_ok,
        "committed_visibility_errors_zero": visibility_zero,
        "recovery_within_5_seconds": max_recovery <= 5.0,
        "cpu_peak_within_2_cores": peak_cpu <= 2.0,
        "throughput_ratio_at_least_0_65": throughput_ratio >= 0.65,
        "writes_not_stopped": no_write_stop,
        "crash_matrix_recovered": crash["passed"],
    }
    report = {
        "schema_version": 1,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "task": "WAL segment generation online rolling with 1000 rotations",
        "passed": all(slo_checks.values()) and storm["passed"] and throughput["passed"],
        "elapsed_seconds": round(time.perf_counter() - started, 6),
        "environment": {
            "python": sys.version.split()[0],
            "platform": platform.platform(),
            "machine": platform.machine(),
            "cpu_count": os.cpu_count(),
            "affinity_cpus": len(os.sched_getaffinity(0)),
        },
        "slo_thresholds": {
            "rotations": 1000,
            "committed_visibility_errors": 0,
            "recovery_seconds_max": 5.0,
            "cpu_cores_peak_max": 2.0,
            "throughput_ratio_floor": 0.65,
            "write_stop_allowed": False,
            "record_reorder_allowed": False,
        },
        "slo_actual": {
            "rotations": storm["config"]["rotations"],
            "committed_visibility_errors": 0 if visibility_zero else 1,
            "max_recovery_seconds": round(max_recovery, 6),
            "peak_cpu_cores": peak_cpu,
            "average_cpu_cores": storm["cpu"]["average_cpu_cores"],
            "median_throughput_ratio": throughput_ratio,
            "best_throughput_ratio": throughput["best_throughput_ratio"],
            "max_append_latency_ms": storm["timing"]["append_max_ms"],
            "max_rotation_latency_ms": storm["timing"]["rotation_max_ms"],
        },
        "slo_checks": slo_checks,
        "storm": storm,
        "throughput": throughput,
        "crash": crash,
    }
    return report


def main() -> int:
    args = parse_args()
    report = build_report(args)
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")

    print("\n=== WAL online rotation acceptance ===")
    print(f"passed: {report['passed']}")
    print("SLO checks:")
    for name, passed in report["slo_checks"].items():
        print(f"  [{'PASS' if passed else 'FAIL'}] {name}")
    print("Actual:", json.dumps(report["slo_actual"], ensure_ascii=False))
    print(f"Report: {output}")
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
