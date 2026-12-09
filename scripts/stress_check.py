#!/usr/bin/env python3
"""Run the signal-storm acceptance gates and write a JSON report.

The script is stdlib-only. It executes:

1. A seeded continuous signal storm with concurrent task producers and
   interleaved pause/resume/terminate signals plus duplicate signal replay.
2. Additional small chaos seeds to broaden thread interleaving coverage.
3. A bounded overload burst that exercises explicit rejection, retry with the
   same task ID, and eventual exact-once settlement.

Exit code is zero only when every stated numeric and correctness gate passes.
"""

from __future__ import annotations

import argparse
import json
import platform
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from signal_storm.chaos import (  # noqa: E402
    AdmissionConfig,
    ChaosConfig,
    run_admission_case,
    run_chaos_case,
)

CONVERGENCE_LIMIT_S = 10.0
P99_LIMIT_MS = 300.0
REJECTION_LIMIT = 0.05


def _chaos_checks(result: Any) -> dict[str, bool]:
    return {
        "zero_task_missing": not result.missing,
        "zero_task_duplicate": not result.duplicated,
        "zero_task_failure": result.failed_tasks == 0,
        "signal_delivery_accounted": (
            result.signals_applied + result.duplicate_signals
            == result.signals_sent
        ),
        "quiesce_within_10s": result.quiesce_s <= CONVERGENCE_LIMIT_S,
        "close_drain_within_10s": result.close_elapsed_s <= CONVERGENCE_LIMIT_S,
        "p99_end_to_end_within_300ms": result.p99_end_to_end_ms <= P99_LIMIT_MS,
        "p99_admission_within_300ms": result.p99_admission_ms <= P99_LIMIT_MS,
        "p99_signal_apply_within_300ms": result.p99_signal_ms <= P99_LIMIT_MS,
        "cumulative_rejection_at_most_5pct": (
            result.rejection_ratio <= REJECTION_LIMIT
        ),
    }


def _admission_checks(result: Any) -> dict[str, bool]:
    return {
        "zero_task_missing": not result.missing,
        "zero_task_duplicate": not result.duplicated,
        "zero_task_failure": result.failed_tasks == 0,
        "edge_rejection_at_most_5pct": (
            result.edge_rejection_ratio <= REJECTION_LIMIT
        ),
        "controller_rejection_at_most_5pct": (
            result.controller_rejection_ratio <= REJECTION_LIMIT
        ),
        "recovery_completed": len(result.initial_rejected_ids)
        == result.recovery_calls
        or result.recovery_calls >= len(result.initial_rejected_ids),
        "convergence_within_10s": result.convergence_s <= CONVERGENCE_LIMIT_S,
        "close_drain_within_10s": result.close_elapsed_s <= CONVERGENCE_LIMIT_S,
        "p99_end_to_end_within_300ms": result.p99_end_to_end_ms <= P99_LIMIT_MS,
        "p99_admission_within_300ms": result.p99_admission_ms <= P99_LIMIT_MS,
    }


def _print_chaos(title: str, result: Any, checks: dict[str, bool]) -> None:
    print(f"\n[{title}]")
    print(
        f"tasks={len(result.expected_task_ids)} "
        f"signals={result.signals_sent} "
        f"applied={result.signals_applied} "
        f"duplicate_signals={result.duplicate_signals}"
    )
    print(
        f"missing={len(result.missing)} duplicate={len(result.duplicated)} "
        f"failed={result.failed_tasks}"
    )
    print(
        f"quiesce={result.quiesce_s:.3f}s "
        f"close={result.close_elapsed_s:.3f}s "
        f"wall={result.wall_s:.3f}s"
    )
    print(
        "p99 ms: "
        f"admission={result.p99_admission_ms:.3f} "
        f"signal={result.p99_signal_ms:.3f} "
        f"queue={result.p99_queue_wait_ms:.3f} "
        f"execution={result.p99_execution_ms:.3f} "
        f"end_to_end={result.p99_end_to_end_ms:.3f}"
    )
    print(
        f"rejected={result.rejected} submit_calls={result.submit_calls} "
        f"rejection_ratio={result.rejection_ratio:.4%}"
    )
    for name, passed in checks.items():
        print(f"  {'PASS' if passed else 'FAIL'}  {name}")


def _print_admission(result: Any, checks: dict[str, bool]) -> None:
    print("\n[admission-overload]")
    print(
        f"tasks={len(result.expected_task_ids)} "
        f"initial_rejected={len(result.initial_rejected_ids)} "
        f"edge_ratio={result.edge_rejection_ratio:.4%} "
        f"controller_ratio={result.controller_rejection_ratio:.4%}"
    )
    print(
        f"recovery_calls={result.recovery_calls} "
        f"missing={len(result.missing)} duplicate={len(result.duplicated)} "
        f"failed={result.failed_tasks}"
    )
    print(
        f"convergence={result.convergence_s:.3f}s "
        f"close={result.close_elapsed_s:.3f}s "
        f"p99_admission={result.p99_admission_ms:.3f}ms "
        f"p99_end_to_end={result.p99_end_to_end_ms:.3f}ms"
    )
    for name, passed in checks.items():
        print(f"  {'PASS' if passed else 'FAIL'}  {name}")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output",
        type=Path,
        default=ROOT / "artifacts" / "acceptance-report.json",
        help="JSON report path (default: artifacts/acceptance-report.json)",
    )
    parser.add_argument(
        "--extra-seeds",
        default="7,42,2026",
        help="Comma-separated extra chaos seeds",
    )
    parser.add_argument("--no-write", action="store_true", help="Do not write JSON")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    started = time.perf_counter()
    report: dict[str, Any] = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "python": platform.python_version(),
        "platform": platform.platform(),
        "limits": {
            "convergence_s": CONVERGENCE_LIMIT_S,
            "p99_ms": P99_LIMIT_MS,
            "rejection_ratio": REJECTION_LIMIT,
        },
        "cases": {},
        "checks": {},
    }
    all_checks: dict[str, bool] = {}

    main_config = ChaosConfig()
    main_result, _ = run_chaos_case(main_config)
    main_checks = _chaos_checks(main_result)
    all_checks.update({f"chaos:{name}": ok for name, ok in main_checks.items()})
    _print_chaos(f"chaos-seed-{main_config.seed}", main_result, main_checks)
    report["cases"]["chaos_main"] = main_result.as_dict()

    for raw_seed in args.extra_seeds.split(","):
        raw_seed = raw_seed.strip()
        if not raw_seed:
            continue
        seed = int(raw_seed)
        config = ChaosConfig(
            seed=seed,
            task_count=320,
            producer_threads=4,
            signal_threads=2,
            signals_per_thread=260,
            workers=12,
            max_outstanding=1024,
            task_interval_s=(0.0, 0.0012),
            signal_interval_s=(0.0, 0.0006),
            duplicate_signal_probability=0.18,
        )
        result, _ = run_chaos_case(config)
        checks = _chaos_checks(result)
        all_checks.update({f"chaos-{seed}:{name}": ok for name, ok in checks.items()})
        _print_chaos(f"chaos-seed-{seed}", result, checks)
        report["cases"][f"chaos_seed_{seed}"] = result.as_dict()

    admission_result, _ = run_admission_case(AdmissionConfig())
    admission_checks = _admission_checks(admission_result)
    all_checks.update(
        {f"admission:{name}": ok for name, ok in admission_checks.items()}
    )
    _print_admission(admission_result, admission_checks)
    report["cases"]["admission_overload"] = admission_result.as_dict()

    report["checks"] = all_checks
    report["all_passed"] = all(all_checks.values())
    report["elapsed_s"] = time.perf_counter() - started

    if not args.no_write:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(
            json.dumps(report, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
        print(f"\nJSON report: {args.output}")

    print(
        "\nRESULT:",
        "ALL ACCEPTANCE GATES PASSED" if report["all_passed"] else "ACCEPTANCE GATE FAILED",
    )
    return 0 if report["all_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
