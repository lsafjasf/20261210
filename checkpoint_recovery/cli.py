"""Command-line entry point for real subprocess crash/recovery experiments."""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

from .faults import CRASH_POINTS, CrashPlan
from .pipeline import CheckpointPipeline, build_workload


def add_workload_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--root", required=True, help="scenario directory")
    parser.add_argument("--groups", type=int, default=24)
    parser.add_argument("--records", type=int, default=64)
    parser.add_argument("--value-size", type=int, default=128)
    parser.add_argument("--seed", type=int, default=20261210)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Multi-stage checkpoint recovery")
    subparsers = parser.add_subparsers(dest="command", required=True)

    run_parser = subparsers.add_parser("run", help="run the workload once")
    add_workload_arguments(run_parser)
    run_parser.add_argument("--crash-point", choices=CRASH_POINTS)
    run_parser.add_argument("--crash-group", type=int, default=1)
    run_parser.add_argument("--deadline", type=float)

    recover_parser = subparsers.add_parser("recover", help="recover and verify")
    add_workload_arguments(recover_parser)
    recover_parser.add_argument("--deadline", type=float, default=15.0)

    return parser


def workload_from_args(args: argparse.Namespace):
    return build_workload(
        group_count=args.groups,
        records_per_group=args.records,
        value_size=args.value_size,
        seed=args.seed,
    )


def emit(payload: dict) -> None:
    print(json.dumps(payload, ensure_ascii=False, sort_keys=True), flush=True)


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    workload = workload_from_args(args)

    if args.command == "run":
        crash_plan = (
            CrashPlan(
                point=args.crash_point,
                group_id=args.crash_group,
                exit_process=True,
            )
            if args.crash_point
            else None
        )
        started = time.perf_counter()
        with CheckpointPipeline(args.root, workload, crash_plan=crash_plan) as pipeline:
            report = pipeline.run(deadline_seconds=args.deadline)
            verification = pipeline.verify()
            storage = pipeline.storage_metrics()
        emit(
            {
                "command": "run",
                "wall_seconds": time.perf_counter() - started,
                "report": report.as_dict(),
                "verify": verification,
                "storage": storage,
            }
        )
        return 0 if verification["ok"] else 2

    if args.command == "recover":
        started = time.perf_counter()
        with CheckpointPipeline(args.root, workload) as pipeline:
            report = pipeline.recover(deadline_seconds=args.deadline)
            verification = pipeline.verify()
            storage = pipeline.storage_metrics()
        payload = {
            "command": "recover",
            "wall_seconds": time.perf_counter() - started,
            "recovery_elapsed_seconds": report.elapsed_seconds,
            "report": report.as_dict(),
            "verify": verification,
            "storage": storage,
        }
        emit(payload)
        if not verification["ok"]:
            return 2
        if report.elapsed_seconds > args.deadline + 1e-9:
            print("recovery exceeded deadline", file=sys.stderr)
            return 3
        if storage["checkpoint_overhead_ratio"] > 0.10:
            print("checkpoint storage overhead exceeded 10%", file=sys.stderr)
            return 4
        return 0

    parser.error(f"unknown command {args.command}")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
