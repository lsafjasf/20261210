"""Threaded load simulation and hard-SLO verification for switch mode.

The scenarios exercise the real coordinator, pools, lease manager and fence
with real threads (no mocked timing inside the data path), so queue boundedness,
lease fencing and convergence are measured rather than assumed:

* ``run_loaded_cutover`` — steady traffic on the old generation while a timed
  handoff migrates connections, leases and queued requests to the new one.
* ``run_target_unhealthy_rollback`` — the new target fails its probe; the
  switch rolls back inside the recovery budget and traffic keeps succeeding
  on old, then a retry cuts over after the target recovers.
* ``run_duplicate_retries`` — same request ids are retried concurrently and
  across generations during convergence; the shared fence yields one mutation
  per key and zero dual-write conflicts.

Run ``python3 -m dbswitch.simulation`` (exit code 1 if any SLO is violated).
"""

from __future__ import annotations

import sys
import threading
import time
from dataclasses import dataclass, field

from .controller import DatabaseSwitcher
from .database import Database
from .types import Receipt, StaleGenerationError, SwitchLimits


@dataclass(slots=True)
class SloReport:
    name: str
    total_requests: int
    succeeded: int
    failed: int
    failure_ratio: float
    switch_seconds: float
    recovered: bool
    max_queue_wait: float
    throughput_min_ratio: float
    throughput_buckets: dict[int, int]
    bucket_baseline: int
    dual_write_conflicts: int
    cross_store_attempts: int
    requests_migrated: int
    leases_migrated: int
    old_connections_retired: int
    new_connections_ready: int
    pending_leases: int
    failure_reason: str | None = None
    checks: list[str] = field(default_factory=list)

    def header_line(self) -> str:
        return (
            f"{self.name}: total={self.total_requests} ok={self.succeeded} "
            f"failed={self.failed} ratio={self.failure_ratio:.6f} "
            f"switch={self.switch_seconds:.3f}s recovered={self.recovered} "
            f"max_queue={self.max_queue_wait:.3f}s "
            f"throughput_min_ratio={self.throughput_min_ratio:.3f} "
            f"buckets={self.throughput_buckets} baseline={self.bucket_baseline} "
            f"dual_write_conflicts={self.dual_write_conflicts} "
            f"cross_store={self.cross_store_attempts} "
            f"migrated_req={self.requests_migrated} "
            f"migrated_leases={self.leases_migrated} "
            f"old_retired={self.old_connections_retired} "
            f"new_ready={self.new_connections_ready} "
            f"pending_leases={self.pending_leases} "
            f"reason={self.failure_reason}"
        )


def throughput_profile(
    finish_times: list[float],
    *,
    switch_start: float,
    window_seconds: float = 0.5,
) -> tuple[float, dict[int, int]]:
    """Return (worst switch-neighborhood rate / steady baseline rate, buckets).

    Both baseline and dip windows use completion timestamps on the same clock.
    The dip sweep stays inside the active workload span so pipeline fill and
    tail drain artifacts are not counted as a switch throughput drop.
    """
    times = sorted(finish_times)
    buckets: dict[int, int] = {}
    for moment in times:
        bucket = int(moment)
        buckets[bucket] = buckets.get(bucket, 0) + 1

    def count_between(left: float, right: float) -> int:
        return sum(1 for moment in times if left <= moment < right)

    base_left = switch_start - window_seconds
    base_right = switch_start
    base_rate = count_between(base_left, base_right) / window_seconds
    if base_rate <= 0:
        return 1.0, buckets

    worst_rate = float("inf")
    left = switch_start - window_seconds
    end = switch_start + window_seconds
    while left <= end + 1e-9:
        rate = count_between(left, left + window_seconds) / window_seconds
        worst_rate = min(worst_rate, rate)
        left += 0.05
    return worst_rate / base_rate, buckets


def run_loaded_cutover(
    *,
    requests: int = 600,
    arrival_rate: float = 300.0,
    operation_delay: float = 0.08,
    capacity: int = 32,
    switch_at: float = 1.0,
    limits: SwitchLimits | None = None,
) -> SloReport:
    """Drive staggered real traffic through one timed cutover."""
    old = Database("old", generation=1, epoch=1, writable=True)
    new = Database("new", generation=2, epoch=0, writable=False)
    switcher = DatabaseSwitcher(
        old=old,
        new=new,
        old_capacity=capacity,
        new_capacity=capacity,
        limits=limits or SwitchLimits(),
    )

    start = time.monotonic()
    finish_times: list[float] = []
    finish_lock = threading.Lock()
    errors: list[str] = []
    error_lock = threading.Lock()

    def worker(index: int, request_id: str) -> None:
        target = start + index / arrival_rate
        wait_for = target - time.monotonic()
        if wait_for > 0:
            time.sleep(wait_for)
        try:
            switcher.request(request_id, f"value-{index}",
                             operation_delay=operation_delay)
            with finish_lock:
                finish_times.append(time.monotonic() - start)
        except Exception as exc:  # recorded as a failed request
            with error_lock:
                errors.append(f"{request_id}: {type(exc).__name__}: {exc}")

    threads = [
        threading.Thread(
            target=worker,
            args=(index, f"req-{index:05d}"),
            name=f"load-{index}",
        )
        for index in range(requests)
    ]
    for thread in threads:
        thread.start()

    time.sleep(max(0.0, switch_at - (time.monotonic() - start)))
    switch_start = time.monotonic() - start
    switch_report = switcher.switch()

    for thread in threads:
        thread.join(timeout=30.0)
        if thread.is_alive():
            with error_lock:
                errors.append(f"thread {thread.name} did not finish")

    snapshot = switcher.snapshot()
    observations = switcher.observations()
    migrated_observations = sum(1 for obs in observations if obs.migrated)
    max_queue = switcher.max_queue_wait
    ratio, buckets = throughput_profile(
        finish_times, switch_start=switch_start
    )

    old_keys = set(old.data())
    new_keys = set(new.data())
    succeeded = requests - len(errors)
    report = SloReport(
        name="loaded-cutover",
        total_requests=requests,
        succeeded=succeeded,
        failed=len(errors),
        failure_ratio=len(errors) / requests,
        switch_seconds=switch_report.elapsed_seconds,
        recovered=switch_report.recovered,
        max_queue_wait=max_queue,
        throughput_min_ratio=ratio,
        throughput_buckets=buckets,
        bucket_baseline=int(arrival_rate),
        dual_write_conflicts=switcher.fence.dual_write_conflicts(),
        cross_store_attempts=switcher.fence.cross_store_replays,
        requests_migrated=switch_report.requests_migrated,
        leases_migrated=switch_report.leases_migrated,
        old_connections_retired=switch_report.old_connections_retired,
        new_connections_ready=switch_report.new_connections_ready,
        pending_leases=switcher.leases.pending_count(),
        failure_reason=switch_report.failure_reason,
    )
    report.checks = _check_loaded(
        report,
        snapshot=snapshot,
        old_keys=old_keys,
        new_keys=new_keys,
        migrated_observations=migrated_observations,
        errors=errors,
        capacity=capacity,
        fence_unique=switcher.fence.unique_keys(),
    )
    return report


def _check_loaded(
    report: SloReport,
    *,
    snapshot: dict[str, object],
    old_keys: set[str],
    new_keys: set[str],
    migrated_observations: int,
    errors: list[str],
    capacity: int,
    fence_unique: int,
) -> list[str]:
    limits = SwitchLimits()
    checks: list[tuple[bool, str]] = [
        (report.failure_ratio < limits.max_failure_ratio,
         f"failure ratio {report.failure_ratio:.6f} < 0.001"),
        (report.switch_seconds <= limits.max_switch_seconds,
         f"switch {report.switch_seconds:.3f}s <= 5.0s"),
        (report.max_queue_wait <= limits.max_queue_seconds,
         f"max queue wait {report.max_queue_wait:.3f}s <= 1.0s"),
        (report.throughput_min_ratio >= limits.min_throughput_ratio,
         f"throughput ratio {report.throughput_min_ratio:.3f} >= 0.80"),
        (report.dual_write_conflicts == 0, "dual-write conflicts == 0"),
        (report.requests_migrated >= 1,
         f"queued requests migrated ({report.requests_migrated})"),
        (migrated_observations == report.requests_migrated,
         "migration observations match report"),
        (report.old_connections_retired == capacity,
         f"all {capacity} old connections retired"),
        (report.new_connections_ready == capacity,
         f"new pool has {capacity} ready connections"),
        (snapshot["active_old_leases"] == 0, "no active old leases"),
        (snapshot["pending_requests"] == 0, "no pending requests"),
        (report.pending_leases == 0, "no release-pending leases"),
        (old_keys.isdisjoint(new_keys), "request keys land on one generation"),
        (len(old_keys) + len(new_keys) == report.total_requests,
         "every request committed exactly once"),
        (fence_unique == report.total_requests, "fence has one receipt per key"),
        (snapshot["phase"] == "STABLE_NEW", "phase is STABLE_NEW"),
        (not errors, f"no worker errors ({errors[:2]})"),
    ]
    return [
        f"{'PASS' if ok else 'FAIL'}: {label}" for ok, label in checks
    ]


def run_target_unhealthy_rollback(
    *, requests: int = 16, capacity: int = 8
) -> SloReport:
    """Target probe fails -> bounded rollback to old, then retry cutover."""
    old = Database("old", generation=1, epoch=1, writable=True)
    new = Database(
        "new", generation=2, epoch=0, writable=False, reachable=False
    )
    switcher = DatabaseSwitcher(
        old=old,
        new=new,
        old_capacity=capacity,
        new_capacity=capacity,
    )
    start = time.monotonic()
    errors: list[str] = []
    finish_times: list[float] = []
    lock = threading.Lock()

    def worker(index: int) -> None:
        time.sleep(index * 0.01)
        try:
            switcher.request(
                f"rb-{index:03d}", f"v{index}", operation_delay=0.02
            )
            with lock:
                finish_times.append(time.monotonic() - start)
        except Exception as exc:
            errors.append(f"rb-{index}: {type(exc).__name__}: {exc}")

    threads = [threading.Thread(target=worker, args=(i,))
               for i in range(requests)]
    for thread in threads:
        thread.start()
    time.sleep(0.05)
    rollback_report = switcher.switch()
    post_rollback = switcher.request("rb-post", "still-old")

    for thread in threads:
        thread.join(timeout=15.0)

    new.set_reachable(True)
    retry_report = switcher.switch()
    post_retry = switcher.request("rb-after-retry", "on-new")

    report = SloReport(
        name="target-unhealthy-rollback",
        total_requests=requests + 2,
        succeeded=requests + 2 - len(errors),
        failed=len(errors),
        failure_ratio=len(errors) / (requests + 2),
        switch_seconds=rollback_report.elapsed_seconds,
        recovered=rollback_report.recovered,
        max_queue_wait=switcher.max_queue_wait,
        throughput_min_ratio=1.0,
        throughput_buckets={},
        bucket_baseline=0,
        dual_write_conflicts=switcher.fence.dual_write_conflicts(),
        cross_store_attempts=switcher.fence.cross_store_replays,
        requests_migrated=retry_report.requests_migrated,
        leases_migrated=retry_report.leases_migrated,
        old_connections_retired=retry_report.old_connections_retired,
        new_connections_ready=retry_report.new_connections_ready,
        pending_leases=switcher.leases.pending_count(),
        failure_reason=rollback_report.failure_reason,
    )
    report.checks = [
        f"{'PASS' if rollback_report.switched is False else 'FAIL'}: "
        "unhealthy target does not cut over",
        f"{'PASS' if rollback_report.recovered else 'FAIL'}: "
        "rollback report marks recovery",
        f"{'PASS' if rollback_report.elapsed_seconds <= 5.0 else 'FAIL'}: "
        f"rollback within 5s ({rollback_report.elapsed_seconds:.3f}s)",
        f"{'PASS' if post_rollback.generation == old.generation else 'FAIL'}: "
        "traffic after rollback still routes to old",
        f"{'PASS' if retry_report.switched else 'FAIL'}: "
        "retry after target recovery cuts over",
        f"{'PASS' if post_retry.generation == new.generation else 'FAIL'}: "
        "traffic after retry routes to new",
        f"{'PASS' if not errors else 'FAIL'}: no rollback-scenario errors "
        f"({errors[:2]})",
        f"{'PASS' if report.dual_write_conflicts == 0 else 'FAIL'}: "
        "dual-write conflicts == 0",
    ]
    return report


def run_duplicate_retries(*, storm_threads: int = 16) -> SloReport:
    """Concurrent and cross-generation retries must collapse to one mutation."""
    old = Database("old", generation=1, epoch=1)
    new = Database("new", generation=2, epoch=0, writable=False)
    switcher = DatabaseSwitcher(old=old, new=new, old_capacity=8,
                                new_capacity=8)

    first = switcher.request("dup-cross", "same-payload")
    cutover = switcher.switch()
    cross_retry = switcher.request("dup-cross", "same-payload")

    results: list[Receipt] = []
    errors: list[str] = []
    barrier = threading.Barrier(storm_threads)
    result_lock = threading.Lock()

    def storm() -> None:
        barrier.wait()
        try:
            receipt = switcher.request("storm-key", "storm-payload")
            with result_lock:
                results.append(receipt)
        except Exception as exc:
            with result_lock:
                errors.append(f"{type(exc).__name__}: {exc}")

    threads = [threading.Thread(target=storm) for _ in range(storm_threads)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=15.0)

    stale_old_rejected = False
    try:
        old.write("late-old-write", "x", epoch=old.epoch)
    except StaleGenerationError:
        stale_old_rejected = True
    stale_new_rejected = False
    try:
        new.write("late-new-write", "x", epoch=1)
    except StaleGenerationError:
        stale_new_rejected = True

    unique_receipts = {receipt for receipt in results}
    fence = switcher.fence
    report = SloReport(
        name="duplicate-retries",
        total_requests=2 + storm_threads,
        succeeded=2 + len(results),
        failed=len(errors),
        failure_ratio=len(errors) / (2 + storm_threads),
        switch_seconds=cutover.elapsed_seconds,
        recovered=False,
        max_queue_wait=switcher.max_queue_wait,
        throughput_min_ratio=1.0,
        throughput_buckets={},
        bucket_baseline=0,
        dual_write_conflicts=fence.dual_write_conflicts(),
        cross_store_attempts=fence.cross_store_replays,
        requests_migrated=cutover.requests_migrated,
        leases_migrated=cutover.leases_migrated,
        old_connections_retired=cutover.old_connections_retired,
        new_connections_ready=cutover.new_connections_ready,
        pending_leases=switcher.leases.pending_count(),
    )
    report.checks = [
        f"{'PASS' if cross_retry is first else 'FAIL'}: "
        "cross-generation retry returns the first receipt",
        f"{'PASS' if cross_retry.generation == old.generation else 'FAIL'}: "
        "retry is not re-applied to the new store",
        f"{'PASS' if fence.cross_store_replays >= 1 else 'FAIL'}: "
        "cross-store replay counted",
        f"{'PASS' if len(results) == storm_threads and not errors else 'FAIL'}: "
        f"all {storm_threads} concurrent retries returned "
        f"(errors={errors[:2]})",
        f"{'PASS' if len(unique_receipts) == 1 else 'FAIL'}: "
        "concurrent same-key calls share one receipt",
        f"{'PASS' if old.apply_count == 1 else 'FAIL'}: "
        f"old store applied exactly one key ({old.apply_count})",
        f"{'PASS' if new.apply_count == 1 else 'FAIL'}: "
        f"new store applied exactly one key ({new.apply_count})",
        f"{'PASS' if report.dual_write_conflicts == 0 else 'FAIL'}: "
        "zero dual-write conflicts",
        f"{'PASS' if fence.keys_on_multiple_stores() == set() else 'FAIL'}: "
        "no key touches multiple stores",
        f"{'PASS' if stale_old_rejected else 'FAIL'}: "
        "fenced old generation rejects writes",
        f"{'PASS' if stale_new_rejected else 'FAIL'}: "
        "stale epoch on new generation is rejected",
    ]
    return report


def run_all() -> list[SloReport]:
    return [
        run_loaded_cutover(),
        run_target_unhealthy_rollback(),
        run_duplicate_retries(),
    ]


def main(argv: list[str] | None = None) -> int:
    argv = argv if argv is not None else sys.argv[1:]
    requests = 600
    if "--requests" in argv:
        requests = int(argv[argv.index("--requests") + 1])
    reports = [
        run_loaded_cutover(requests=requests),
        run_target_unhealthy_rollback(),
        run_duplicate_retries(),
    ]
    failed_checks = 0
    for report in reports:
        print(report.header_line(), flush=True)
        for check in report.checks:
            print(f"  {check}", flush=True)
            if check.startswith("FAIL"):
                failed_checks += 1
    if failed_checks:
        print(f"SLO VERIFICATION FAILED: {failed_checks} check(s)")
        return 1
    print("all SLO assertions passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
