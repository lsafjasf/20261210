"""Acceptance benchmark for the coupled gray-route controller.

Targets:
  - canary share error <= 0.10 percentage point for both DB and MQ
  - routing convergence and stability within 10 seconds
  - ramp rate can be set to 10 percentage points per hour
  - zero cross-version duplicate writes
  - read/write error rate < 0.1%
  - peak RSS <= 256 MB
"""

from __future__ import annotations

import math
import os
import resource
import threading
import time

from grayroute.executor import (
    ExecutionMetrics,
    Executor,
    SimulatedDatabase,
    SimulatedMessageBus,
)
from grayroute.model import Lane, RolloutSnapshot, route_decision
from grayroute.ramp import RAMP_10PCT_PER_HOUR, RolloutRamp
from grayroute.router import Router
from grayroute.store import SnapshotStore


MEMORY_LIMIT_BYTES = 256 * 1024 * 1024
CONVERGENCE_LIMIT_S = 10.0
MAX_ERROR_RATE = 0.001
ROUTE_SAMPLE = 200_000
CONVERGENCE_SAMPLE = 5_000
READ_OPERATIONS = 500_000
WRITE_OPERATIONS = 50_000
WORKER_THREADS = 8
SYNC_INTERVAL_S = 0.20
BACKEND_FAILURE_RATE = 0.002


def make_initial_snapshot() -> RolloutSnapshot:
    return RolloutSnapshot(
        generation=1,
        canary_bps=1_000,
        salt="release-20261210",
        stable=Lane("stable", "db.stable", "mq.stable"),
        canary=Lane("canary", "db.canary", "mq.canary"),
    )


def report(checks: list[tuple[str, bool, str]]) -> None:
    ok = True
    for name, passed, detail in checks:
        ok &= passed
        print(f"[{'PASS' if passed else 'FAIL'}] {name} ({detail})")
    raise SystemExit(0 if ok else 1)


def routing_checks(snapshot: RolloutSnapshot) -> tuple[list, dict]:
    canary = 0
    target_mismatches = 0
    deterministic_mismatches = 0

    for index in range(ROUTE_SAMPLE):
        key = f"tenant-{index}"
        decision = route_decision(snapshot, key)
        if decision.is_canary:
            canary += 1
        expected_database = (
            snapshot.canary.database if decision.is_canary else snapshot.stable.database
        )
        expected_topic = (
            snapshot.canary.message_topic
            if decision.is_canary
            else snapshot.stable.message_topic
        )
        if decision.targets() != (expected_database, expected_topic):
            target_mismatches += 1
        second = route_decision(snapshot, key)
        if (
            second.lane,
            second.database,
            second.message_topic,
        ) != (decision.lane, decision.database, decision.message_topic):
            deterministic_mismatches += 1

    canary_share = canary / ROUTE_SAMPLE
    share_error_pp = abs(canary_share - snapshot.canary_bps / 10_000) * 100
    checks = [
        (
            "DB/MQ target pair is always from one lane",
            target_mismatches == 0,
            f"{target_mismatches} mismatches",
        ),
        (
            "same key is deterministic",
            deterministic_mismatches == 0,
            f"{deterministic_mismatches} mismatches",
        ),
        (
            "canary share error <= 0.10pp",
            share_error_pp <= 0.10,
            f"{canary_share:.4%} vs {snapshot.canary_bps / 10_000:.2%} "
            f"({share_error_pp:.4f}pp)",
        ),
    ]
    details = {
        "canary_share": canary_share,
        "share_error_pp": share_error_pp,
        "target_mismatches": target_mismatches,
        "deterministic_mismatches": deterministic_mismatches,
    }
    return checks, details


def convergence_checks(
    store: SnapshotStore, initial: RolloutSnapshot
) -> tuple[list, dict]:
    routers = [
        Router(store, sync_interval_s=SYNC_INTERVAL_S)
        for _ in range(WORKER_THREADS)
    ]
    stop = threading.Event()

    def traffic(router: Router) -> None:
        while not stop.is_set():
            for index in range(64):
                router.begin_request(f"converge-{index}")

    threads = [threading.Thread(target=traffic, args=(router,), daemon=True) for router in routers]
    for thread in threads:
        thread.start()

    next_weight = 5_000
    target = initial.with_weight(next_weight)
    change_at = time.monotonic()
    store.publish(target)

    while time.monotonic() - change_at < CONVERGENCE_LIMIT_S:
        if all(router.snapshot.generation >= target.generation for router in routers):
            break
        time.sleep(0.005)

    converged_at = time.monotonic()
    convergence_s = converged_at - change_at
    all_caught_up = all(
        router.snapshot.generation >= target.generation for router in routers
    )
    sample_keys = [f"stable-sample-{index}" for index in range(CONVERGENCE_SAMPLE)]
    before = {
        key: route_decision(routers[0].snapshot, key).targets()
        for key in sample_keys
    }

    time.sleep(0.5)
    after = {
        key: route_decision(routers[0].snapshot, key).targets()
        for key in sample_keys
    }
    flips = sum(before[key] != after[key] for key in sample_keys)

    same_weight_generation = target.with_weight(next_weight)
    store.publish(same_weight_generation)
    refresh_at = time.monotonic()
    for router in routers:
        router.wait_for_generation(same_weight_generation.generation)
    refresh_s = time.monotonic() - refresh_at
    stable_after_new_generation = {
        key: route_decision(routers[0].snapshot, key).targets()
        for key in sample_keys
    }
    flips_after_generation = sum(
        stable_after_new_generation[key] != before[key] for key in sample_keys
    )
    stop.set()
    for thread in threads:
        thread.join(timeout=1.0)

    checks = [
        (
            "weight change converges < 10s",
            all_caught_up and convergence_s < CONVERGENCE_LIMIT_S,
            f"{convergence_s:.3f}s, {WORKER_THREADS} routers",
        ),
        (
            "routes stable for a constant weight",
            flips == 0,
            f"{flips} flips over {CONVERGENCE_SAMPLE} keys",
        ),
        (
            "same weight in a new generation is stable",
            flips_after_generation == 0 and refresh_s < CONVERGENCE_LIMIT_S,
            f"{flips_after_generation} flips, refresh {refresh_s:.3f}s",
        ),
    ]
    details = {
        "convergence_s": convergence_s,
        "flips": flips,
        "flips_after_generation": flips_after_generation,
        "refresh_s": refresh_s,
    }
    return checks, details


def ramp_checks() -> tuple[list, dict]:
    initial = RolloutSnapshot(
        generation=1,
        canary_bps=0,
        salt="ramp-salt",
        stable=Lane("stable", "db.stable", "mq.stable"),
        canary=Lane("canary", "db.canary", "mq.canary"),
    )
    store = SnapshotStore(initial)
    now = [0.0]
    ramp = RolloutRamp(store, RAMP_10PCT_PER_HOUR, clock=lambda: now[0])
    ramp.set_target(10_000)
    completion = ramp.completion_time_s()

    weights = [0]
    for _ in range(10):
        now[0] += 3_600.0
        snapshot = ramp.advance(now[0])
        weights.append(snapshot.canary_bps)

    step_deltas = [b - a for a, b in zip(weights, weights[1:])]
    elapsed_hours = now[0] / 3_600.0
    rate = weights[-1] / elapsed_hours
    checks = [
        (
            "ramp converges in finite time",
            math.isclose(completion, 36_000.0) and weights[-1] == 10_000,
            f"completion {completion / 3_600:.0f}h, final {weights[-1] / 100:.2f}%",
        ),
        (
            "ramp supports 10pp/hour",
            max(step_deltas) == 1_000
            and math.isclose(rate, RAMP_10PCT_PER_HOUR.upward_bps_per_hour),
            f"steps {step_deltas}, rate {rate / 100:.1f}pp/hour",
        ),
    ]
    details = {
        "weights": weights,
        "completion_s": completion,
        "rate_bps_per_hour": rate,
    }
    return checks, details


def duplicate_write_checks(initial: RolloutSnapshot) -> tuple[list, dict]:
    store = SnapshotStore(initial.with_weight(3_000))
    router = Router(store, sync_interval_s=SYNC_INTERVAL_S)
    database = SimulatedDatabase(max_dedupe_entries=20_000)
    messages = SimulatedMessageBus(max_dedupe_entries=20_000)
    executor = Executor(
        router,
        database,
        messages,
        max_attempts=2,
        max_pinned_requests=10_000,
    )

    original: list[tuple[str, str, str]] = []
    for index in range(2_000):
        operation_id = f"pin-{index}"
        key = f"pin-key-{index}"
        result = executor.write(operation_id, key, f"payload-{index}")
        original.append((operation_id, key, result.route.version))

    store.publish(store.load().with_weight(10_000))
    replay_mismatches = 0
    for operation_id, key, version in original:
        result = executor.write(operation_id, key, f"payload-{operation_id}")
        if result.route.version != version:
            replay_mismatches += 1

    checks = [
        (
            "retries stay on the pinned version",
            replay_mismatches == 0,
            f"{replay_mismatches} version changes across weight update",
        ),
        (
            "duplicate writes are zero",
            database.accepted_writes == 2_000
            and messages.accepted_publishes == 2_000
            and database.cross_version_duplicates == 0
            and messages.cross_version_duplicates == 0,
            f"db {database.accepted_writes}, mq {messages.accepted_publishes}, "
            f"deduped attempts {database.duplicate_attempts + messages.duplicate_attempts}",
        ),
    ]
    details = {
        "replay_mismatches": replay_mismatches,
        "db_writes": database.accepted_writes,
        "mq_publishes": messages.accepted_publishes,
        "deduped_attempts": database.duplicate_attempts + messages.duplicate_attempts,
    }
    return checks, details


def workload_checks(initial: RolloutSnapshot) -> tuple[list, dict]:
    store = SnapshotStore(initial)
    router = Router(store, sync_interval_s=SYNC_INTERVAL_S)
    database = SimulatedDatabase(
        failure_rate=BACKEND_FAILURE_RATE,
        max_dedupe_entries=100_000,
        seed=11,
    )
    messages = SimulatedMessageBus(
        failure_rate=BACKEND_FAILURE_RATE,
        max_dedupe_entries=100_000,
        seed=12,
    )
    metrics = ExecutionMetrics()
    executor = Executor(
        router,
        database,
        messages,
        metrics=metrics,
        max_attempts=3,
        max_pinned_requests=50_000,
    )
    errors: list[str] = []
    stop_publisher = threading.Event()

    def publish_weight_changes() -> None:
        weights = (2_000, 5_000, 8_000, 1_000, 3_000, 7_000)
        index = 0
        while not stop_publisher.is_set():
            store.publish(store.load().with_weight(weights[index % len(weights)]))
            index += 1
            time.sleep(0.05)

    def worker(thread_id: int) -> None:
        per_thread_reads = READ_OPERATIONS // WORKER_THREADS
        per_thread_writes = WRITE_OPERATIONS // WORKER_THREADS
        read_start = thread_id * per_thread_reads
        write_start = thread_id * per_thread_writes
        for offset in range(per_thread_reads):
            key = f"tenant-{(read_start + offset) % ROUTE_SAMPLE}"
            try:
                executor.read(f"r{thread_id}-{offset}", key)
            except Exception as exc:  # benchmark records, does not hide failures
                errors.append(f"read {thread_id}/{offset}: {exc}")
        for offset in range(per_thread_writes):
            key = f"tenant-{(write_start + offset) % ROUTE_SAMPLE}"
            try:
                executor.write(
                    f"w{thread_id}-{offset}", key, f"payload-{thread_id}-{offset}"
                )
            except Exception as exc:
                errors.append(f"write {thread_id}/{offset}: {exc}")

    publisher = threading.Thread(target=publish_weight_changes, daemon=True)
    workers = [
        threading.Thread(target=worker, args=(index,), daemon=True)
        for index in range(WORKER_THREADS)
    ]
    publisher.start()
    started = time.monotonic()
    for thread in workers:
        thread.start()
    for thread in workers:
        thread.join()
    elapsed = time.monotonic() - started
    stop_publisher.set()
    publisher.join(timeout=1.0)

    snap = metrics.snapshot()
    successful_writes = snap["writes"] - snap["write_errors"]
    expected_writes = WORKER_THREADS * (WRITE_OPERATIONS // WORKER_THREADS)
    checks = [
        (
            "read/write error rate < 0.1%",
            snap["error_rate"] < MAX_ERROR_RATE,
            f"{snap['error_rate']:.6%}, {len(errors)} surfaced errors",
        ),
        (
            "no cross-version writes under live weight changes",
            database.cross_version_duplicates == 0
            and messages.cross_version_duplicates == 0
            and database.accepted_writes == expected_writes
            and messages.accepted_publishes == expected_writes,
            f"db accepted {database.accepted_writes}, mq accepted "
            f"{messages.accepted_publishes}, expected {expected_writes}",
        ),
        (
            "idempotent retries are exercised",
            database.duplicate_attempts + messages.duplicate_attempts > 0,
            f"{database.duplicate_attempts + messages.duplicate_attempts} "
            "deduped attempts",
        ),
    ]
    details = {
        "elapsed_s": elapsed,
        "metrics": snap,
        "successful_writes": successful_writes,
        "db_writes": database.accepted_writes,
        "mq_publishes": messages.accepted_publishes,
        "db_duplicate_attempts": database.duplicate_attempts,
        "mq_duplicate_attempts": messages.duplicate_attempts,
    }
    return checks, details


def memory_checks() -> tuple[list, dict]:
    peak_bytes = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024
    limit_mb = MEMORY_LIMIT_BYTES / 1024 / 1024
    checks = [
        (
            "peak extra RSS <= 256 MB",
            peak_bytes <= MEMORY_LIMIT_BYTES,
            f"peak RSS {peak_bytes / 1024 / 1024:.1f} MB (limit {limit_mb:.0f} MB)",
        )
    ]
    return checks, {"peak_bytes": peak_bytes}


def main() -> None:
    snapshot = make_initial_snapshot()
    all_checks: list[tuple[str, bool, str]] = []

    checks, details = routing_checks(snapshot)
    all_checks.extend(checks)
    print(
        f"routing : canary {details['canary_share']:.4%}, "
        f"error {details['share_error_pp']:.4f}pp"
    )

    store = SnapshotStore(snapshot)
    checks, details = convergence_checks(store, snapshot)
    all_checks.extend(checks)
    print(
        f"control : convergence {details['convergence_s']:.3f}s, "
        f"flips {details['flips']}/{details['flips_after_generation']}"
    )

    checks, details = ramp_checks()
    all_checks.extend(checks)
    print(
        f"ramp    : {details['completion_s'] / 3_600:.0f}h, "
        f"{details['rate_bps_per_hour'] / 100:.1f}pp/hour"
    )

    checks, details = duplicate_write_checks(snapshot)
    all_checks.extend(checks)
    print(
        f"idem    : replay mismatches {details['replay_mismatches']}, "
        f"deduped attempts {details['deduped_attempts']}"
    )

    checks, details = workload_checks(snapshot)
    all_checks.extend(checks)
    print(
        f"workload: {details['elapsed_s']:.1f}s, "
        f"error {details['metrics']['error_rate']:.6%}, "
        f"db {details['db_writes']}, mq {details['mq_publishes']}"
    )

    checks, _ = memory_checks()
    all_checks.extend(checks)
    report(all_checks)


if __name__ == "__main__":
    main()
