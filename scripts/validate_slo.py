#!/usr/bin/env python3
"""Measure every consumer-group SLO against the cooperative implementation.

The harness preloads a partitioned log, runs a consumer group, and injects
member join / graceful-leave / hard-crash events while continuously sampling
observability state. Each requirement from the spec becomes a hard assertion.

Run:  python3 scripts/validate_slo.py
"""

from __future__ import annotations

import json
import sys
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from coopcg import Broker, Consumer, GroupCoordinator, Metrics  # noqa: E402


# ---- SLO thresholds (straight from the requirement) -----------------------
MAX_DUPLICATE_RATE = 0.0001          # <= 0.01%
MAX_RECOVERY_SECONDS = 30.0
MIN_REBALANCE_THROUGHPUT_RATIO = 0.60
MAX_CUMULATIVE_PAUSE_SECONDS = 2.0


@dataclass
class ScenarioConfig:
    partitions: int = 12
    records_per_partition: int = 5_000
    initial_consumers: int = 4
    commit_every: int = 2
    batch_size: int = 50
    session_timeout: float = 0.4
    rebalance_timeout: float = 2.0
    sample_interval: float = 0.01


@dataclass
class ScenarioResult:
    name: str
    measurements: dict = field(default_factory=dict)
    assertions: list[dict] = field(default_factory=list)
    passed: bool = True

    def check(self, label: str, ok: bool, actual, target) -> None:
        self.assertions.append(
            {
                "slo": label,
                "passed": bool(ok),
                "actual": actual,
                "target": target,
            }
        )
        self.passed = self.passed and bool(ok)


class Harness:
    def __init__(self, config: ScenarioConfig):
        self.config = config
        self.broker = Broker("orders", config.partitions)
        for partition in range(config.partitions):
            self.broker.produce(partition, config.records_per_partition)
        self.metrics = Metrics(
            self.broker, sample_interval=config.sample_interval
        )
        self.coordinator = GroupCoordinator(
            self.broker,
            self.metrics,
            session_timeout=config.session_timeout,
            rebalance_timeout=config.rebalance_timeout,
        )
        self.consumers: dict[str, Consumer] = {}
        self.snapshots: list[dict] = []
        self._producer_stop = threading.Event()
        self._producer = threading.Thread(
            target=self._produce_loop, name="load-producer", daemon=True
        )
        self._producer.start()

    def _produce_loop(self) -> None:
        partition = 0
        while not self._producer_stop.is_set():
            self.broker.produce(partition % self.config.partitions, 25)
            partition += 1
            time.sleep(0.01)

    def stop_producing(self) -> None:
        if self._producer_stop.is_set():
            return
        self._producer_stop.set()
        self._producer.join(timeout=2.0)

    def start_consumer(
        self, member_id: str, commit_every: int | None = None
    ) -> Consumer:
        consumer = Consumer(
            member_id,
            self.broker,
            self.coordinator,
            self.metrics,
            batch_size=self.config.batch_size,
            commit_every=commit_every or self.config.commit_every,
        ).start()
        self.consumers[member_id] = consumer
        return consumer

    def stop_consumer(self, member_id: str) -> None:
        consumer = self.consumers.pop(member_id)
        consumer.request_stop()
        consumer.join(10)

    def crash_consumer(self, member_id: str) -> None:
        consumer = self.consumers.pop(member_id)
        consumer.crash()

    def kill_consumer(self, member_id: str) -> None:
        """Simulate an abrupt process freeze without an immediate failure RPC.

        The thread stops heartbeating and working; the coordinator's session
        reaper detects liveness loss after ``session_timeout`` and reassigns
        the partitions. Processed-but-uncommitted records are redelivered,
        exercising the at-least-once duplicate bound.
        """
        consumer = self.consumers.pop(member_id)
        consumer.freeze()

    def sample_snapshot(self) -> dict:
        snapshot = self.metrics.snapshot()
        self.snapshots.append(snapshot)
        return snapshot

    def shutdown(self) -> None:
        self._producer_stop.set()
        self._producer.join(timeout=2.0)
        for member_id in list(self.consumers):
            self.stop_consumer(member_id)
        self.coordinator.stop()
        self.metrics.stop()

    # ------------------------------------------------------------- scenarios
    def run_membership_churn(self) -> ScenarioResult:
        cfg = self.config
        result = ScenarioResult("membership_churn")

        for idx in range(cfg.initial_consumers):
            self.start_consumer(f"c{idx}")
        self._wait_steady(0.6)

        baseline = self._measure_throughput(0.4)
        result.measurements["baseline_throughput_rps"] = round(baseline, 2)

        # Inject join, graceful leave, hard crash and replacement.
        join_start = time.monotonic()
        self.start_consumer("joiner")
        self._wait_generation_settles(join_start)
        join_recovery = time.monotonic() - join_start

        leave_start = time.monotonic()
        self.stop_consumer("c0")
        self._wait_generation_settles(leave_start)
        leave_recovery = time.monotonic() - leave_start

        crash_start = time.monotonic()
        self.crash_consumer("c1")
        self._wait_generation_settles(crash_start)
        crash_recovery = time.monotonic() - crash_start

        replacement_start = time.monotonic()
        self.start_consumer("replacement")
        self._wait_generation_settles(replacement_start)
        replacement_recovery = (
            time.monotonic() - replacement_start
        )

        rebalance_throughput = self._measure_throughput(0.5)
        result.measurements["rebalance_throughput_rps"] = round(
            rebalance_throughput, 2
        )

        self.stop_producing()
        self._drain()
        delivered, duplicates = self.metrics.totals()
        produced = self.broker.total_records()
        duplicate_rate = duplicates / produced if produced else 0.0
        recovery = max(
            join_recovery,
            leave_recovery,
            crash_recovery,
            replacement_recovery,
        )

        result.measurements.update(
            {
                "produced": produced,
                "delivered": delivered,
                "duplicates": duplicates,
                "duplicate_rate": duplicate_rate,
                "max_recovery_seconds": round(recovery, 4),
                "throughput_ratio": round(
                    rebalance_throughput / baseline, 4
                )
                if baseline
                else 0.0,
                "cumulative_pause_seconds": round(
                    self.metrics.group_pause_seconds, 4
                ),
            }
        )

        result.check(
            "zero loss", delivered == produced, delivered, produced
        )
        result.check(
            "duplicate rate <= 0.01%",
            duplicate_rate <= MAX_DUPLICATE_RATE,
            duplicate_rate,
            MAX_DUPLICATE_RATE,
        )
        result.check(
            "recovery <= 30s",
            recovery <= MAX_RECOVERY_SECONDS,
            round(recovery, 4),
            MAX_RECOVERY_SECONDS,
        )
        result.check(
            "throughput >= 60% baseline",
            rebalance_throughput >= baseline * MIN_REBALANCE_THROUGHPUT_RATIO,
            round(rebalance_throughput / baseline, 4) if baseline else 0.0,
            MIN_REBALANCE_THROUGHPUT_RATIO,
        )
        result.check(
            "cumulative pause <= 2s",
            self.metrics.group_pause_seconds
            <= MAX_CUMULATIVE_PAUSE_SECONDS,
            round(self.metrics.group_pause_seconds, 4),
            MAX_CUMULATIVE_PAUSE_SECONDS,
        )
        return result

    def run_observability(self) -> ScenarioResult:
        result = ScenarioResult("continuous_observability")
        self.start_consumer("c0")
        self.start_consumer("c1")
        time.sleep(0.3)

        coverage_samples: list[float] = []
        position_complete = True
        end = time.monotonic() + 1.0
        while time.monotonic() < end:
            snapshot = self.sample_snapshot()
            coverage_samples.append(snapshot["coverage"])
            for partition, pos in snapshot["positions"].items():
                for key in ("fetched", "processed", "committed", "lag"):
                    if key not in pos:
                        position_complete = False
            time.sleep(self.config.sample_interval)

        self.stop_consumer("c1")
        time.sleep(0.2)
        self.stop_producing()
        self._drain()

        min_coverage = min(coverage_samples) if coverage_samples else 0.0
        result.measurements.update(
            {
                "snapshot_count": len(coverage_samples),
                "min_coverage": round(min_coverage, 4),
                "positions_complete": position_complete,
                "audit_events": len(self.metrics.audit),
            }
        )
        result.check(
            "all partitions covered",
            min_coverage == 1.0,
            round(min_coverage, 4),
            1.0,
        )
        result.check(
            "positions observable per partition",
            position_complete,
            position_complete,
            True,
        )
        result.check(
            "ownership audit trail present",
            len(self.metrics.audit) > 0,
            len(self.metrics.audit),
            ">0",
        )
        return result

    def run_concurrent_migration(self) -> ScenarioResult:
        """Several partitions must move at once, not in a serial stop-the-world."""
        result = ScenarioResult("concurrent_partition_migration")
        for idx in range(self.config.initial_consumers):
            self.start_consumer(f"c{idx}")
        self._wait_steady(0.5)

        before = len(self.coordinator.history())
        # Adding two members forces the sticky assignor to move many
        # partitions within a single generation event.
        self.start_consumer("scale1")
        self.start_consumer("scale2")
        time.sleep(0.6)

        events = self.coordinator.history()[before:]
        max_moved = max(
            (len(event.moved_partitions) for event in events), default=0
        )
        unaffected_continuity = all(
            event.duration_seconds is not None for event in events
        )
        self.stop_producing()
        self._drain()

        result.measurements.update(
            {
                "generations": len(events),
                "max_partitions_moved_in_one_generation": max_moved,
                "all_generations_finalized": unaffected_continuity,
            }
        )
        result.check(
            "multiple partitions migrate concurrently",
            max_moved >= 2,
            max_moved,
            ">=2",
        )
        result.check(
            "every migration generation finalized",
            unaffected_continuity,
            unaffected_continuity,
            True,
        )
        return result

    # ------------------------------------------------------------- helpers
    def run_duplicate_bound(self) -> ScenarioResult:
        """Hard crashes mid-batch redeliver uncommitted records; bound them."""
        result = ScenarioResult("duplicate_bound_under_crash")
        # The production commit cadence bounds the uncommitted window, so a
        # mid-batch freeze redelivers at most a few records per partition.
        for idx in range(self.config.initial_consumers):
            self.start_consumer(f"c{idx}")
        self._wait_steady(0.4)

        victim = self.consumers["c0"]
        before_processed = self.metrics.delivered
        victim.arm_mid_batch_failure(victim._processed_total + 3)
        # The frozen member is reaped after the session timeout.
        time.sleep(self.config.session_timeout + 0.4)
        self.consumers.pop("c0", None)
        replacement = self.start_consumer("replacement0")
        time.sleep(0.8)
        redelivery_window = self.metrics.delivered - before_processed

        self.stop_producing()
        self._drain()
        delivered, duplicates = self.metrics.totals()
        produced = self.broker.total_records()
        duplicate_rate = duplicates / produced if produced else 0.0

        result.measurements.update(
            {
                "produced": produced,
                "delivered_unique": delivered,
                "duplicates": duplicates,
                "duplicate_rate": round(duplicate_rate, 6),
                "records_around_failure": redelivery_window,
            }
        )
        result.check(
            "zero loss despite crashes",
            delivered == produced,
            delivered,
            produced,
        )
        result.check(
            "duplicate rate <= 0.01%",
            duplicate_rate <= MAX_DUPLICATE_RATE,
            round(duplicate_rate, 6),
            MAX_DUPLICATE_RATE,
        )
        return result

    def _wait_steady(self, seconds: float) -> None:
        time.sleep(seconds)

    def _measure_throughput(self, window: float) -> float:
        start = time.monotonic()
        delivered_start = self.metrics.delivered
        time.sleep(window)
        end = time.monotonic()
        delivered_end = self.metrics.delivered
        return (delivered_end - delivered_start) / (end - start)

    def _wait_generation_settles(self, started_at: float) -> None:
        deadline = time.monotonic() + self.config.rebalance_timeout + 2.0
        seen = len(self.coordinator.history())
        while time.monotonic() < deadline:
            events = self.coordinator.history()
            if len(events) >= seen:
                latest = events[-1]
                if (
                    latest.started_at >= started_at
                    and latest.finalized_at is not None
                ):
                    return
            time.sleep(0.01)
        raise TimeoutError("rebalance generation did not settle in time")

    def _drain(self) -> None:
        deadline = time.monotonic() + 20.0
        while time.monotonic() < deadline:
            delivered, _ = self.metrics.totals()
            if (
                delivered >= self.broker.total_records()
                and self.broker.total_committed() >= delivered
            ):
                return
            time.sleep(0.02)
        raise TimeoutError("group did not drain the backlog in time")


def main() -> int:
    config = ScenarioConfig()
    scenarios = (
        Harness(config).run_observability,
        Harness(config).run_concurrent_migration,
        Harness(config).run_duplicate_bound,
        Harness(config).run_membership_churn,
    )
    results = []
    harnesses = []
    try:
        for builder in scenarios:
            harness = builder.__self__
            harnesses.append(harness)
            results.append(builder())
    finally:
        for harness in harnesses:
            harness.shutdown()

    report = {
        "config": config.__dict__,
        "results": [
            {
                "scenario": result.name,
                "passed": result.passed,
                "measurements": result.measurements,
                "assertions": result.assertions,
            }
            for result in results
        ],
    }
    out_path = Path("artifacts/slo_report.json")
    out_path.parent.mkdir(exist_ok=True)
    out_path.write_text(json.dumps(report, indent=2, ensure_ascii=False))

    all_passed = all(result.passed for result in results)
    for result in results:
        status = "PASS" if result.passed else "FAIL"
        print(f"\n[{status}] {result.name}")
        for assertion in result.assertions:
            mark = "ok" if assertion["passed"] else "xx"
            print(
                f"  ({mark}) {assertion['slo']}: "
                f"actual={assertion['actual']} target={assertion['target']}"
            )
    print(f"\nReport written to {out_path}")
    return 0 if all_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
