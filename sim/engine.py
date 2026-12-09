"""Simulation engine: load generation, wiring, and SLO measurement."""

from __future__ import annotations

import random
from dataclasses import dataclass, field

from .clock import Clock
from .coordinator import Coordinator, Phase
from .instance import DatabaseInstance
from .ledger import CommitLedger
from .proxy import Proxy, RequestClass, WriteResult


@dataclass
class SloReport:
    total_writes: int
    successful_writes: int
    lost_committed_writes: int
    duplicate_effects: int
    connect_attempts: int
    connect_failures: int
    connect_fail_ratio: float
    takeover_seconds: float
    freeze_seconds: float
    max_queue_wait: float
    queue_timeouts: int
    throughput_min_ratio: float
    critical_p99: float
    best_effort_p99: float
    phase_seconds: dict[str, float]
    long_connections: int
    migrated_connections: int
    rebinds: int

    def assert_slos(self) -> None:
        assert self.lost_committed_writes == 0, "S1 violated: committed writes lost"
        assert self.duplicate_effects == 0, "S1 violated: write applied twice"
        assert self.connect_fail_ratio < 0.001, "S2 violated: connect failures >= 0.1%"
        assert self.takeover_seconds <= 5.0, "S3 violated: takeover > 5s"
        assert self.max_queue_wait <= 2.0 + 1e-9, "S4 violated: queue wait > 2s"
        assert self.throughput_min_ratio >= 0.85, "S5 violated: throughput dip > 15%"
        assert self.critical_p99 <= 0.200, "S6 violated: CRITICAL p99 > 200ms"


@dataclass
class Simulation:
    duration: float = 30.0
    writes_per_second: float = 400.0
    best_effort_share: float = 0.3
    long_connections: int = 5000
    network_fault_p: float = 0.0
    seed: int = 7
    freeze_seconds: float = 0.10
    takeover_at: float = 5.0
    fail_phase: Phase | None = None

    clock: Clock = field(default_factory=Clock)
    results: list[WriteResult] = field(default_factory=list)
    throughput_buckets: dict[int, int] = field(default_factory=dict)
    arrival_time: dict[int, float] = field(default_factory=dict)

    def run(self) -> SloReport:
        rng = random.Random(self.seed)
        old = DatabaseInstance(name="old-primary", epoch=1)
        cand = DatabaseInstance(name="candidate", epoch=1, writable=False)
        ledger = CommitLedger()
        proxy = Proxy(
            clock=self.clock,
            old_primary=old,
            candidate=cand,
            ledger=ledger,
            network_fault_p=self.network_fault_p,
            rng=rng,
        )
        coordinator = Coordinator(
            clock=self.clock,
            fail_after=self.fail_phase,
            on_fence=self._fence_hook(old, proxy),
            on_promote=self._promote_hook(cand, proxy),
            on_route_flip=lambda: self._flip_and_replay(proxy, coordinator),
            on_serving=lambda: None,
            on_stable=lambda: self._record_all(proxy.expire_queued()),
        )
        coordinator.freeze_window = self.freeze_seconds

        self._schedule_load(proxy, coordinator, rng)
        self.clock.schedule(
            self.takeover_at,
            lambda: coordinator.start_takeover(),
        )
        self.clock.schedule(
            self.takeover_at + 0.01,
            lambda: proxy.migrate_long_connections(self.long_connections),
        )
        self.clock.run_until(self.duration)

        return self._build_report(proxy, coordinator, old, cand, ledger)

    # -- internals ---------------------------------------------------------

    def _schedule_load(
        self, proxy: Proxy, coordinator: Coordinator, rng: random.Random
    ) -> None:
        interval = 1.0 / self.writes_per_second
        ticks = int(self.duration / interval)

        for tick in range(ticks):
            arrival = tick * interval
            req_class = (
                RequestClass.BEST_EFFORT
                if rng.random() < self.best_effort_share
                else RequestClass.CRITICAL
            )

            def fire(tick: int = tick, req_class: RequestClass = req_class) -> None:
                key = tick
                self.arrival_time[key] = self.clock.now
                result = proxy.submit_write(key, req_class, coordinator.epoch, lsn=key)
                self._record(result)

            self.clock.schedule(arrival, fire)

    def _record(self, result: WriteResult) -> None:
        self.results.append(result)
        if result.ok:
            bucket = int(self.arrival_time.get(result.key, self.clock.now))
            self.throughput_buckets[bucket] = self.throughput_buckets.get(bucket, 0) + 1

    def _record_all(self, results: list[WriteResult]) -> None:
        for result in results:
            self._record(result)

    @staticmethod
    def _fence_hook(old: DatabaseInstance, proxy: Proxy):
        def fence() -> None:
            old.fence()
            proxy.enter_freeze()

        return fence

    @staticmethod
    def _promote_hook(cand: DatabaseInstance, proxy: Proxy):
        def promote(new_epoch: int) -> None:
            cand.promote(new_epoch)
            proxy.update_epoch(new_epoch)

        return promote

    def _flip_and_replay(self, proxy: Proxy, coordinator: Coordinator) -> None:
        proxy.flip_route()

        def pump() -> None:
            self._record_all(
                proxy.drain_queues(coordinator.epoch, lambda key: key)
            )
            if proxy.queue_depth() > 0:
                self.clock.schedule(0.01, pump)

        self.clock.schedule(0.0, pump)

    def _build_report(
        self,
        proxy: Proxy,
        coordinator: Coordinator,
        old: DatabaseInstance,
        cand: DatabaseInstance,
        ledger: CommitLedger,
    ) -> SloReport:
        committed = ledger.committed_keys()
        final_keys = cand.committed_keys() | old.committed_keys()
        lost = len(committed - final_keys)
        duplicate_effects = len(ledger.double_commit_keys())

        successful = [r for r in self.results if r.ok]
        critical = sorted(r.latency for r in successful if r.req_class == RequestClass.CRITICAL)
        best_effort = sorted(
            r.latency for r in successful if r.req_class == RequestClass.BEST_EFFORT
        )

        baseline = self.writes_per_second
        ratios = [
            self.throughput_buckets.get(bucket, 0) / baseline
            for bucket in range(int(self.duration))
        ]

        return SloReport(
            total_writes=len(self.results),
            successful_writes=len(successful),
            lost_committed_writes=lost,
            duplicate_effects=duplicate_effects,
            connect_attempts=proxy.connect_attempts,
            connect_failures=proxy.connect_failures,
            connect_fail_ratio=(
                proxy.connect_failures / proxy.connect_attempts
                if proxy.connect_attempts
                else 0.0
            ),
            takeover_seconds=coordinator.total_duration,
            freeze_seconds=self.freeze_seconds,
            max_queue_wait=max(
                proxy._critical_queue.max_served_wait,
                proxy._best_effort_queue.max_served_wait,
            ),
            queue_timeouts=(
                proxy._critical_queue.timeouts + proxy._best_effort_queue.timeouts
            ),
            throughput_min_ratio=min(ratios) if ratios else 1.0,
            critical_p99=_percentile(critical, 99),
            best_effort_p99=_percentile(best_effort, 99),
            phase_seconds={
                timing.name: timing.duration for timing in coordinator.timings
            },
            long_connections=proxy.long_connections,
            migrated_connections=proxy.migrated_connections,
            rebinds=proxy.rebinds,
        )


def _percentile(sorted_values: list[float], pct: float) -> float:
    if not sorted_values:
        return 0.0
    index = min(len(sorted_values) - 1, int(round(pct / 100 * len(sorted_values))) - 1)
    return sorted_values[max(index, 0)]
