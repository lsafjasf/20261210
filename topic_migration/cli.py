"""Command line entry point for the migration simulation."""

from __future__ import annotations

import argparse
import json
import sys

from .migration import MigrationPlan
from .simulation import SimulationConfig, run_simulation


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m topic_migration.cli",
        description="Simulate a topic migration across two independent clusters.",
    )
    parser.add_argument("--backlog", type=int, default=1_000_000)
    parser.add_argument("--partitions", type=int, default=16)
    parser.add_argument("--baseline-rate", type=float, default=5_000.0)
    parser.add_argument("--throughput-factor", type=float, default=0.75)
    parser.add_argument("--budget-seconds", type=float, default=600.0)
    parser.add_argument("--incoming-rate", type=float, default=0.0)
    parser.add_argument("--initial-consumed", type=int, default=0)
    parser.add_argument("--duplicate-injections", type=int, default=1)
    parser.add_argument("--batch-size", type=int, default=2_000)
    parser.add_argument("--consume-batch-size", type=int, default=5_000)
    parser.add_argument(
        "--plan-only",
        action="store_true",
        help="Print capacity math without materializing the backlog.",
    )
    return parser


def _plan_payload(args: argparse.Namespace) -> dict[str, object]:
    plan = MigrationPlan(
        source="source",
        target="target",
        topic="orders",
        partitions=args.partitions,
        backlog_messages=args.backlog,
        baseline_rate=args.baseline_rate,
        throughput_factor=args.throughput_factor,
        budget_seconds=args.budget_seconds,
        incoming_rate=args.incoming_rate,
        batch_size=args.batch_size,
    )
    return {
        "backlog_messages": plan.backlog_messages,
        "baseline_rate": plan.baseline_rate,
        "throughput_factor": plan.throughput_factor,
        "effective_rate": plan.effective_rate,
        "incoming_rate": plan.incoming_rate,
        "net_catch_up_rate": plan.net_catch_up_rate,
        "catch_up_seconds": plan.catch_up_seconds,
        "budget_seconds": plan.budget_seconds,
        "minimum_baseline_rate": plan.minimum_baseline_rate,
        "capacity_ok": not plan.violations(),
        "violations": plan.violations(),
    }


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    if args.plan_only:
        payload = _plan_payload(args)
        print(json.dumps(payload, ensure_ascii=False, indent=2))
        return 0 if payload["capacity_ok"] else 2

    config = SimulationConfig(
        backlog_messages=args.backlog,
        partitions=args.partitions,
        baseline_rate=args.baseline_rate,
        throughput_factor=args.throughput_factor,
        budget_seconds=args.budget_seconds,
        incoming_rate=args.incoming_rate,
        initial_consumed=args.initial_consumed,
        duplicate_injections=args.duplicate_injections,
        batch_size=args.batch_size,
        consume_batch_size=args.consume_batch_size,
    )
    result = run_simulation(config)
    payload = {
        "ok": result.ok,
        "source_messages": result.source_messages,
        "target_messages": result.target_messages,
        "target_positions": result.target_positions,
        "report": result.report,
        "notes": result.notes,
    }
    print(json.dumps(payload, ensure_ascii=False, indent=2))
    return 0 if result.ok else 2


if __name__ == "__main__":
    sys.exit(main())
