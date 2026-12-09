#!/usr/bin/env python3
"""End-to-end acceptance for the crash-consistent batch WAL.

The script writes a machine-readable report and exits nonzero only when a
safety or SLO gate fails.  It does not require pytest or network access.
"""

from __future__ import annotations
import argparse
import json
import os
import platform
import shutil
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from batchwal import BatchCommitLog, recover_directory  # noqa: E402
from batchwal.crashlab import run_crash_matrix, run_subprocess_kill_matrix  # noqa: E402
import benchmark as benchmark_module  # noqa: E402

RECOVERY_BUDGET_SECONDS = 10.0
THROUGHPUT_RATIO_BUDGET = 0.80


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def run_unit_tests(workdir: Path) -> dict:
    tmpdir = workdir / "tmp"
    tmpdir.mkdir(parents=True, exist_ok=True)
    env = os.environ.copy()
    env["TMPDIR"] = str(tmpdir)
    command = [
        sys.executable,
        "-m",
        "unittest",
        "discover",
        "-s",
        "tests",
        "-t",
        ".",
        "-v",
    ]
    started = time.perf_counter()
    process = subprocess.run(
        command,
        cwd=REPO_ROOT,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        timeout=240,
        check=False,
    )
    elapsed = time.perf_counter() - started
    log_path = workdir / "unit-tests.log"
    log_path.write_text(process.stdout, encoding="utf-8")
    artifact_log = REPO_ROOT / "artifacts" / "unittest-acceptance.log"
    artifact_log.parent.mkdir(parents=True, exist_ok=True)
    artifact_log.write_text(process.stdout, encoding="utf-8")
    return {
        "command": " ".join(command),
        "returncode": process.returncode,
        "seconds": round(elapsed, 3),
        "log_path": str(artifact_log.relative_to(REPO_ROOT)),
        "passed": process.returncode == 0,
    }


def run_recovery_scale(workdir: Path, record_count: int, records_per_batch: int) -> dict:
    root = workdir / "recovery-scale" / "wal"
    shutil.rmtree(root.parent, ignore_errors=True)
    root.parent.mkdir(parents=True, exist_ok=True)

    expected_payloads: list[bytes] = []
    started_write = time.perf_counter()
    with BatchCommitLog(root, segment_max_bytes=16 * 1024 * 1024) as log:
        remaining = record_count
        batch_index = 0
        while remaining > 0:
            batch_size = min(records_per_batch, remaining)
            records = []
            for item_index in range(batch_size):
                prefix = f"scale-{batch_index:06d}-{item_index:02d}:".encode("ascii")
                payload = prefix + b"p" * max(0, 48 - len(prefix))
                records.append(payload)
            expected_payloads.extend(records)
            log.commit_batch(records)
            remaining -= batch_size
            batch_index += 1
    write_seconds = time.perf_counter() - started_write

    started_recovery = time.perf_counter()
    report = recover_directory(root)
    recovery_seconds = time.perf_counter() - started_recovery
    actual_payloads = [record.payload for record in report.records]
    exact = actual_payloads == expected_payloads
    checks = {
        "record_count_exact": len(report.records) == record_count,
        "payload_order_exact": exact,
        "lsn_sequence_contiguous": report.lsn_sequence_ok,
        "zero_duplicate_lsn": len(report.duplicate_lsns) == 0,
        "zero_conflicts": not report.conflicts,
        "recovery_within_10_seconds": recovery_seconds <= RECOVERY_BUDGET_SECONDS,
    }
    return {
        "record_count": record_count,
        "records_per_batch": records_per_batch,
        "batch_count": (record_count + records_per_batch - 1) // records_per_batch,
        "write_seconds": round(write_seconds, 6),
        "write_record_rps": round(record_count / write_seconds, 2),
        "recovery_seconds": round(recovery_seconds, 6),
        "recovery_budget_seconds": RECOVERY_BUDGET_SECONDS,
        "digest": report.digest,
        "segment_count": len(report.segment_scans),
        "checks": checks,
        "passed": all(checks.values()),
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", default=str(REPO_ROOT / "artifacts" / "crash-consistency-report.json"))
    parser.add_argument("--work-dir", default=str(REPO_ROOT / ".tmp" / "acceptance"))
    parser.add_argument("--seeds", type=int, default=64)
    parser.add_argument("--fault-rounds", type=int, default=2)
    parser.add_argument("--kill-cases", type=int, default=3)
    parser.add_argument("--recovery-records", type=int, default=100_000)
    parser.add_argument("--recovery-batch-size", type=int, default=64)
    parser.add_argument("--quick-benchmark", action="store_true")
    parser.add_argument("--skip-unit-tests", action="store_true")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    workdir = Path(args.work_dir)
    workdir.mkdir(parents=True, exist_ok=True)
    output_path = Path(args.output)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    started = time.perf_counter()
    unit_tests = (
        {"passed": True, "skipped": True}
        if args.skip_unit_tests
        else run_unit_tests(workdir)
    )

    fault_matrix = run_crash_matrix(
        range(1, args.seeds + 1),
        rounds=args.fault_rounds,
        producers=6,
        commits_per_producer=8,
        batch_size=2,
        segment_max_bytes=512,
        crash_delay_range=(0.002, 0.05),
    )

    kill_matrix = run_subprocess_kill_matrix(workdir / "kill-matrix", cases=args.kill_cases)

    recovery_scale = run_recovery_scale(
        workdir,
        record_count=args.recovery_records,
        records_per_batch=args.recovery_batch_size,
    )

    benchmark_args = argparse.Namespace(
        quick=args.quick_benchmark,
        workdir=str(workdir / "benchmark"),
        output=None,
    )
    performance = benchmark_module.run_benchmark(benchmark_args)
    framing_ratio = performance["framing_overhead"]["throughput_ratio"]

    checks = {
        "unit_tests_pass": bool(unit_tests.get("passed")),
        "fault_matrix_zero_loss_zero_duplicate": bool(fault_matrix["passed"]),
        "subprocess_kill_matrix_recovers": bool(kill_matrix["passed"]),
        "recovery_scale_within_10_seconds": recovery_scale["passed"],
        "framing_throughput_at_least_80_percent_baseline": framing_ratio >= THROUGHPUT_RATIO_BUDGET,
        "durable_group_commit_checks_pass": bool(performance["durable_group_commit"]["passed"]),
    }
    passed = all(checks.values())

    report = {
        "uid": "4-0068",
        "generated_at": utc_now(),
        "elapsed_seconds": round(time.perf_counter() - started, 3),
        "environment": {
            "python": sys.version.split()[0],
            "platform": platform.platform(),
            "machine": platform.machine(),
            "cpu_count": os.cpu_count(),
            "cwd": str(REPO_ROOT),
        },
        "requirements": {
            "acked_record_loss": 0,
            "duplicate_lsn": 0,
            "recovery_budget_seconds": RECOVERY_BUDGET_SECONDS,
            "throughput_floor_ratio": THROUGHPUT_RATIO_BUDGET,
            "ack_before_durable": False,
        },
        "checks": checks,
        "passed": passed,
        "unit_tests": unit_tests,
        "fault_matrix_summary": {
            key: value
            for key, value in fault_matrix.items()
            if key != "results" and key != "failures"
        },
        "fault_matrix_failures": fault_matrix["failures"],
        "fault_matrix_results": fault_matrix["results"],
        "subprocess_kill_matrix": kill_matrix,
        "recovery_scale": recovery_scale,
        "performance": performance,
    }
    output_path.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    summary = {
        "passed": passed,
        "output": str(output_path),
        "checks": checks,
        "fault_seeds": f"{fault_matrix['passed_seeds']}/{fault_matrix['seed_count']}",
        "fault_acked_records": fault_matrix["total_acknowledged_records"],
        "kill_cases": f"{sum(result['passed'] for result in kill_matrix['results'])}/{kill_matrix['cases']}",
        "recovery_seconds": recovery_scale["recovery_seconds"],
        "recovery_records": recovery_scale["record_count"],
        "framing_ratio": framing_ratio,
        "elapsed_seconds": report["elapsed_seconds"],
    }
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
