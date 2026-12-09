"""CLI entry: python -m sim [--faults] [--seed N]"""

from __future__ import annotations

import argparse

from .engine import Simulation


def main() -> None:
    parser = argparse.ArgumentParser(description="Primary takeover SLO simulation")
    parser.add_argument("--faults", action="store_true", help="inject network jitter")
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--duration", type=float, default=30.0)
    args = parser.parse_args()

    sim = Simulation(
        duration=args.duration,
        network_fault_p=0.02 if args.faults else 0.0,
        seed=args.seed,
    )
    report = sim.run()

    print("=== Primary Takeover SLO Report ===")
    print(f"writes: total={report.total_writes} ok={report.successful_writes}")
    print(
        f"S1 zero loss: lost={report.lost_committed_writes} "
        f"duplicate_effects={report.duplicate_effects}"
    )
    print(
        f"S2 connect fail ratio: {report.connect_fail_ratio:.5%} "
        f"({report.connect_failures}/{report.connect_attempts})"
    )
    print(f"S3 takeover duration: {report.takeover_seconds:.2f}s (freeze {report.freeze_seconds:.2f}s)")
    for name, seconds in report.phase_seconds.items():
        print(f"   - {name:<12} {seconds:.2f}s")
    print(
        f"S4 queue: max_wait={report.max_queue_wait:.3f}s timeouts={report.queue_timeouts}"
    )
    print(f"S5 throughput min ratio vs baseline: {report.throughput_min_ratio:.2%}")
    print(
        f"S6 p99: critical={report.critical_p99 * 1000:.1f}ms "
        f"best_effort={report.best_effort_p99 * 1000:.1f}ms"
    )
    print(
        f"long connections: {report.migrated_connections}/{report.long_connections} "
        f"migrated, rebinds={report.rebinds}"
    )
    report.assert_slos()
    print("\nAll SLO assertions passed.")


if __name__ == "__main__":
    main()
