"""Acceptance harness for multi-stage checkpoint online recovery.

Run:
    python3 acceptance.py --quick
    python3 acceptance.py

The harness uses only the Python standard library.  It verifies the concrete
three-stage pipeline with real subprocess crashes, cooperative cancellation,
repeated restarts, recovery latency, checkpoint write overhead and storage
overhead.  A JSON report is written to artifacts/acceptance-report.json.
"""

from __future__ import annotations

import argparse
import json
import os
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

from checkpoint_recovery.checkpoint import CheckpointState, CheckpointStore, atomic_write_bytes
from checkpoint_recovery.faults import CRASH_POINTS, CrashPlan
from checkpoint_recovery.pipeline import CheckpointPipeline, build_workload
from checkpoint_recovery.processor import CancelToken, SimulatedPowerLoss

ROOT = Path(__file__).resolve().parent
ARTIFACTS = ROOT / "artifacts"
RUN_ROOT = ROOT / ".tmp" / "acceptance"
REPORT_PATH = ARTIFACTS / "acceptance-report.json"

THRESHOLDS = {
    "recovery_wall_seconds_max": 15.0,
    "checkpoint_overhead_ratio_max": 0.10,
    "checkpoint_write_ratio_max": 1.20,
    "zero_duplicate_or_missing": 0,
}

QUICK_PARAMS: dict[str, Any] = {
    "fault_groups": 6,
    "fault_records": 32,
    "fault_value_size": 128,
    "cancel_groups": 24,
    "cancel_records": 64,
    "cancel_value_size": 128,
    "scale_groups": 80,
    "scale_records": 128,
    "scale_value_size": 128,
    "repeat_cycles": 12,
    "write_iterations": 120,
    "write_warmup": 20,
    "subprocess_timeout": 30,
}

FULL_PARAMS: dict[str, Any] = {
    "fault_groups": 10,
    "fault_records": 64,
    "fault_value_size": 256,
    "cancel_groups": 60,
    "cancel_records": 128,
    "cancel_value_size": 256,
    "scale_groups": 240,
    "scale_records": 256,
    "scale_value_size": 256,
    "repeat_cycles": 16,
    "write_iterations": 300,
    "write_warmup": 50,
    "subprocess_timeout": 60,
}


def environment() -> dict[str, str]:
    env = os.environ.copy()
    env["PYTHONPATH"] = str(ROOT) + os.pathsep + env.get("PYTHONPATH", "")
    env["TMPDIR"] = str(RUN_ROOT)
    return env


def run_cli(args: list[str], timeout: int) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "checkpoint_recovery.cli", *args],
        cwd=ROOT,
        env=environment(),
        capture_output=True,
        text=True,
        timeout=timeout,
    )


def workload_cli_args(params: dict[str, Any], prefix: str) -> list[str]:
    return [
        "--groups",
        str(params[f"{prefix}_groups"]),
        "--records",
        str(params[f"{prefix}_records"]),
        "--value-size",
        str(params[f"{prefix}_value_size"]),
        "--seed",
        "20261210",
    ]


def parse_last_json(output: str) -> dict[str, Any]:
    lines = [line for line in output.strip().splitlines() if line.strip()]
    return json.loads(lines[-1])


def run_fault_matrix(params: dict[str, Any]) -> dict[str, Any]:
    results: list[dict[str, Any]] = []
    failures: list[str] = []
    for point in CRASH_POINTS:
        with tempfile.TemporaryDirectory(prefix=f"fault-{point}-", dir=RUN_ROOT) as temporary:
            root = Path(temporary)
            common = ["--root", str(root), *workload_cli_args(params, "fault")]
            started = time.perf_counter()
            crash = run_cli(
                ["run", *common, "--crash-point", point, "--crash-group", "2"],
                params["subprocess_timeout"],
            )
            crash_wall = time.perf_counter() - started

            started = time.perf_counter()
            recovery = run_cli(
                ["recover", *common, "--deadline", str(THRESHOLDS["recovery_wall_seconds_max"])],
                params["subprocess_timeout"],
            )
            recovery_wall = time.perf_counter() - started

            item: dict[str, Any] = {
                "crash_point": point,
                "crash_returncode": crash.returncode,
                "crash_wall_seconds": round(crash_wall, 6),
                "recovery_returncode": recovery.returncode,
                "recovery_wall_seconds": round(recovery_wall, 6),
            }
            passed = crash.returncode == 87 and "simulated power loss" in crash.stderr
            if recovery.returncode != 0:
                item["recovery_stderr"] = recovery.stderr[-2000:]
                passed = False
            else:
                payload = parse_last_json(recovery.stdout)
                item["recovery_engine_seconds"] = payload["recovery_elapsed_seconds"]
                item["verify"] = payload["verify"]
                item["storage"] = payload["storage"]
                verify = payload["verify"]
                storage = payload["storage"]
                expected_records = params["fault_groups"] * params["fault_records"]
                checks = {
                    "verify_ok": verify["ok"],
                    "delivery_exact": verify["delivery_count"] == expected_records,
                    "publish_exact": verify["publish_count"] == params["fault_groups"],
                    "no_missing": verify["missing_count"] == 0,
                    "no_payload_mismatch": verify["payload_mismatches"] == 0,
                    "recovery_time": recovery_wall <= THRESHOLDS["recovery_wall_seconds_max"],
                    "storage": storage["checkpoint_overhead_ratio"] <= THRESHOLDS["checkpoint_overhead_ratio_max"],
                }
                item["checks"] = checks
                passed = passed and all(checks.values())
            item["passed"] = passed
            results.append(item)
            if not passed:
                failures.append(point)
    return {
        "name": "real_subprocess_crash_matrix",
        "passed": not failures,
        "failure_points": failures,
        "scenarios": results,
    }


def run_cancellation_scenario(params: dict[str, Any]) -> dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix="cancellation-", dir=RUN_ROOT) as temporary:
        root = Path(temporary)
        workload = build_workload(
            group_count=params["cancel_groups"],
            records_per_group=params["cancel_records"],
            value_size=params["cancel_value_size"],
        )
        token = CancelToken()
        with CheckpointPipeline(root, workload, cancel_token=token) as pipeline:
            original_hook = pipeline.processor.event_hook

            def cancellation_hook(event: str, details: dict[str, Any]) -> None:
                if original_hook is not None:
                    original_hook(event, details)
                if (
                    event == "stage_checkpointed"
                    and details.get("group_id") == 3
                    and details.get("stage_index") == 1
                ):
                    token.cancel()

            pipeline.processor.event_hook = cancellation_hook
            report = pipeline.run()
            pending_cursor = (
                pipeline.store.state.pending.stage_cursor
                if pipeline.store.state.pending is not None
                else None
            )
            cancelled = report.cancelled
            cancellation_reason = report.cancellation_reason

        started = time.perf_counter()
        with CheckpointPipeline(root, workload) as recovered:
            recovery = recovered.recover(deadline_seconds=15.0)
            verification = recovered.verify()
            storage = recovered.storage_metrics()
        recovery_wall = time.perf_counter() - started

        checks = {
            "cancellation_observed": cancelled,
            "stopped_at_deliver_boundary": pending_cursor == 2,
            "recovery_ok": verification["ok"],
            "delivery_exact": verification["delivery_count"] == workload.total_records,
            "publish_exact": verification["publish_count"] == workload.group_count,
            "zero_missing": verification["missing_count"] == 0,
            "recovery_time": recovery_wall <= 15.0,
            "storage": storage["checkpoint_overhead_ratio"] <= 0.10,
        }
        return {
            "name": "deterministic_cancellation_recovery",
            "passed": all(checks.values()),
            "checks": checks,
            "cancellation_reason": cancellation_reason,
            "cancelled_report": report.as_dict(),
            "recovery_wall_seconds": round(recovery_wall, 6),
            "recovery_engine_seconds": recovery.elapsed_seconds,
            "verify": verification,
            "storage": storage,
        }


def run_repeated_crash_chain(params: dict[str, Any]) -> dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix="repeat-chain-", dir=RUN_ROOT) as temporary:
        root = Path(temporary)
        workload = build_workload(group_count=12, records_per_group=32, value_size=128)
        cycles: list[dict[str, Any]] = []
        for cycle in range(params["repeat_cycles"]):
            point = CRASH_POINTS[cycle % len(CRASH_POINTS)]
            plan = CrashPlan(point=point, group_id=None, exit_process=False)
            crashed = False
            with CheckpointPipeline(root, workload, crash_plan=plan) as pipeline:
                try:
                    pipeline.run()
                except SimulatedPowerLoss:
                    crashed = True
            cycles.append(
                {
                    "cycle": cycle,
                    "crash_point": point,
                    "raised_power_loss": crashed,
                    "plan_reached": plan.crashed,
                }
            )

        started = time.perf_counter()
        with CheckpointPipeline(root, workload) as recovered:
            recovery = recovered.recover(deadline_seconds=15.0)
            verification = recovered.verify()
            storage = recovered.storage_metrics()
        recovery_wall = time.perf_counter() - started

        checks = {
            "every_cycle_crashed": all(item["raised_power_loss"] for item in cycles),
            "every_point_reached": all(item["plan_reached"] for item in cycles),
            "recovery_ok": verification["ok"],
            "delivery_exact": verification["delivery_count"] == workload.total_records,
            "publish_exact": verification["publish_count"] == workload.group_count,
            "zero_missing": verification["missing_count"] == 0,
            "recovery_time": recovery_wall <= 15.0,
            "storage": storage["checkpoint_overhead_ratio"] <= 0.10,
        }
        return {
            "name": "continuous_half_completion_chain",
            "passed": all(checks.values()),
            "checks": checks,
            "cycle_count": len(cycles),
            "cycles": cycles,
            "recovery_wall_seconds": round(recovery_wall, 6),
            "recovery_engine_seconds": recovery.elapsed_seconds,
            "verify": verification,
            "storage": storage,
        }


def run_scale_recovery(params: dict[str, Any]) -> dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix="scale-recovery-", dir=RUN_ROOT) as temporary:
        root = Path(temporary)
        workload = build_workload(
            group_count=params["scale_groups"],
            records_per_group=params["scale_records"],
            value_size=params["scale_value_size"],
        )
        crash_group = max(1, workload.group_count // 2)
        plan = CrashPlan(
            point="publish_checkpointed",
            group_id=crash_group,
            exit_process=False,
        )
        with CheckpointPipeline(root, workload, crash_plan=plan) as pipeline:
            try:
                pipeline.run()
            except SimulatedPowerLoss:
                pass
        crash_reached = plan.crashed

        started = time.perf_counter()
        with CheckpointPipeline(root, workload) as recovered:
            recovery = recovered.recover(deadline_seconds=15.0)
            verification = recovered.verify()
            storage = recovered.storage_metrics()
        recovery_wall = time.perf_counter() - started

        checks = {
            "mid_scale_crash_reached": crash_reached,
            "recovery_ok": verification["ok"],
            "all_records_delivered": verification["delivery_count"] == workload.total_records,
            "all_groups_published": verification["publish_count"] == workload.group_count,
            "zero_missing": verification["missing_count"] == 0,
            "recovery_within_15s": recovery_wall <= 15.0,
            "checkpoint_storage_within_10pct": storage["checkpoint_overhead_ratio"] <= 0.10,
        }
        return {
            "name": "scale_recovery_budget",
            "passed": all(checks.values()),
            "checks": checks,
            "workload": {
                "groups": workload.group_count,
                "records_per_group": workload.records_per_group,
                "value_size": workload.value_size,
                "state_bytes": workload.state_bytes,
                "total_records": workload.total_records,
            },
            "crash_group": crash_group,
            "recovery_wall_seconds": round(recovery_wall, 6),
            "recovery_engine_seconds": recovery.elapsed_seconds,
            "verify": verification,
            "storage": storage,
        }


def run_checkpoint_write_benchmark(params: dict[str, Any]) -> dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix="write-bench-", dir=RUN_ROOT) as temporary:
        root = Path(temporary)
        baseline_path = root / "baseline-cursor.json"
        checkpoint_dir = root / "checkpoint"
        store = CheckpointStore(checkpoint_dir)

        def write_baseline(index: int) -> None:
            document = json.dumps(
                {"committed_group_id": index, "committed_position": index * 100},
                separators=(",", ":"),
            ).encode("utf-8")
            atomic_write_bytes(baseline_path, document)

        def write_checkpoint(index: int) -> None:
            state = CheckpointState(
                committed_group_id=index,
                committed_position=index * 100,
                generation=index + 1,
            )
            store.save(state)

        for index in range(params["write_warmup"]):
            write_baseline(index)
            write_checkpoint(index)

        baseline_ms: list[float] = []
        checkpoint_ms: list[float] = []
        for index in range(params["write_iterations"]):
            started = time.perf_counter()
            write_baseline(index)
            baseline_ms.append((time.perf_counter() - started) * 1000.0)

            started = time.perf_counter()
            write_checkpoint(index)
            checkpoint_ms.append((time.perf_counter() - started) * 1000.0)

        baseline_median = statistics.median(baseline_ms)
        checkpoint_median = statistics.median(checkpoint_ms)
        ratio = checkpoint_median / baseline_median if baseline_median > 0 else float("inf")
        return {
            "name": "checkpoint_write_overhead",
            "passed": ratio <= THRESHOLDS["checkpoint_write_ratio_max"],
            "iterations": params["write_iterations"],
            "baseline_median_ms": round(baseline_median, 6),
            "multi_stage_checkpoint_median_ms": round(checkpoint_median, 6),
            "slowdown_ratio": round(ratio, 4),
            "threshold_ratio_max": THRESHOLDS["checkpoint_write_ratio_max"],
            "baseline_p95_ms": round(statistics.quantiles(baseline_ms, n=20)[18], 6),
            "checkpoint_p95_ms": round(statistics.quantiles(checkpoint_ms, n=20)[18], 6),
        }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Acceptance tests for checkpoint recovery")
    parser.add_argument("--quick", action="store_true", help="use smaller fault and scale workloads")
    args = parser.parse_args(argv)
    params = QUICK_PARAMS if args.quick else FULL_PARAMS
    mode = "quick" if args.quick else "full"

    RUN_ROOT.mkdir(parents=True, exist_ok=True)
    ARTIFACTS.mkdir(parents=True, exist_ok=True)

    sections = [
        run_fault_matrix(params),
        run_cancellation_scenario(params),
        run_repeated_crash_chain(params),
        run_scale_recovery(params),
        run_checkpoint_write_benchmark(params),
    ]
    report = {
        "task": "multi-stage-online-checkpoint-recovery",
        "mode": mode,
        "generated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "thresholds": THRESHOLDS,
        "overall_passed": all(section["passed"] for section in sections),
        "sections": sections,
    }
    REPORT_PATH.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    print(f"acceptance mode: {mode}")
    for section in sections:
        status = "PASS" if section["passed"] else "FAIL"
        print(f"[{status}] {section['name']}")
        if section["name"] == "checkpoint_write_overhead":
            print(
                f"  write slowdown ratio={section['slowdown_ratio']} "
                f"(limit {section['threshold_ratio_max']}); "
                f"median {section['multi_stage_checkpoint_median_ms']} ms"
            )
        if section["name"] == "scale_recovery_budget":
            print(
                f"  recovery wall={section['recovery_wall_seconds']}s; "
                f"state={section['workload']['state_bytes']} bytes; "
                f"checkpoint overhead="
                f"{section['storage']['checkpoint_overhead_ratio']:.6%}"
            )
        if not section["passed"]:
            print(f"  details: {REPORT_PATH}")
    print(f"report: {REPORT_PATH}")
    return 0 if report["overall_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
