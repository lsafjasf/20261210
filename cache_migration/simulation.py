"""端到端迁移仿真：Zipf 工作负载 + 双集群渐进交接。"""

from __future__ import annotations

import random
from dataclasses import dataclass, field

from .cache import CacheCluster
from .latency import LatencyModel, percentile
from .migration import (
    MigrationConfig,
    MigrationController,
    MigrationPhase,
    TickMetrics,
)
from .origin import Origin, OriginBudget
from .router import DualClusterRouter, RouteResult


class Workload:
    """Zipf 风格的键访问工作负载。"""

    def __init__(
        self,
        key_space_size: int,
        requests_per_tick: int,
        skew: float = 1.1,
        seed: int = 41,
    ) -> None:
        self.key_space_size = key_space_size
        self.requests_per_tick = requests_per_tick
        self._rng = random.Random(seed)
        weights = [
            1.0 / ((rank + 1) ** skew) for rank in range(key_space_size)
        ]
        total = sum(weights)
        self._cumulative: list[float] = []
        running = 0.0
        for weight in weights:
            running += weight / total
            self._cumulative.append(running)

    def next_key(self) -> str:
        point = self._rng.random()
        index = self._bisect(point)
        return f"key:{index:05d}"

    def _bisect(self, point: float) -> int:
        low, high = 0, len(self._cumulative) - 1
        while low < high:
            mid = (low + high) // 2
            if self._cumulative[mid] < point:
                low = mid + 1
            else:
                high = mid
        return low


@dataclass
class SimulationConfig:
    key_space_size: int = 5000
    requests_per_tick: int = 2000
    baseline_ticks: int = 30
    baseline_capacity: int = 1300
    shard_count: int = 16
    skew: float = 1.1
    seed: int = 41
    migration: MigrationConfig = field(default_factory=MigrationConfig)


@dataclass
class TickReport:
    tick: int
    phase: str
    warm_fraction: float
    requests: int
    hit_rate: float
    error_rate: float
    origin_calls: int
    p99_ms: float


class Simulation:
    """串联所有组件并记录每 tick 与汇总指标。"""

    def __init__(self, config: SimulationConfig | None = None) -> None:
        self.config = config or SimulationConfig()
        self.latency = LatencyModel(seed=self.config.seed)
        self.workload = Workload(
            key_space_size=self.config.key_space_size,
            requests_per_tick=self.config.requests_per_tick,
            skew=self.config.skew,
            seed=self.config.seed,
        )
        self.old_cluster = CacheCluster(
            "old", self.config.baseline_capacity, self.config.shard_count
        )
        self.new_cluster = CacheCluster(
            "new", self.config.baseline_capacity, self.config.shard_count
        )
        self.origin = Origin()
        self.budget = OriginBudget(
            baseline_per_tick=float("inf"),
            window_ticks=self.config.migration.gate_window_ticks,
        )
        self.router = DualClusterRouter(
            self.old_cluster,
            self.new_cluster,
            self.origin,
            self.budget,
            self.latency,
        )
        self.controller = MigrationController(
            self.config.migration,
            baseline_origin_per_tick=1.0,
            baseline_capacity=self.config.baseline_capacity,
        )
        self.reports: list[TickReport] = []
        self.baseline_origin_per_tick: float = 0.0
        self.baseline_hit_rate: float = 0.0

    def _reset_origin_guard(self) -> None:
        self.budget = OriginBudget(
            baseline_per_tick=self.baseline_origin_per_tick,
            window_ticks=self.config.migration.gate_window_ticks,
        )
        self.router.budget = self.budget

    def _run_requests(self, count: int) -> tuple[TickMetrics, list[float]]:
        metrics = TickMetrics()
        latencies: list[float] = []
        requests = hits = new_direct_hits = errors = origin_calls = 0
        for _ in range(count):
            result = self._handle_request()
            requests += 1
            if result.is_hit:
                hits += 1
            if result.outcome == "new_hit":
                new_direct_hits += 1
            if result.is_error:
                errors += 1
            if result.outcome == "origin_fetch":
                origin_calls += 1
            latencies.append(result.latency_ms)
        metrics.requests = requests
        metrics.hits = hits
        metrics.new_direct_hits = new_direct_hits
        metrics.errors = errors
        metrics.origin_calls = origin_calls
        metrics.latencies_ms = tuple(latencies)
        return metrics, latencies

    def _handle_request(self) -> RouteResult:
        key = self.workload.next_key()
        return self.router.route(key)

    def run_baseline(self) -> None:
        """只在老集群上测量稳态回源速率与命中率。"""
        origin_before = self.origin.calls
        for _ in range(self.config.baseline_ticks):
            self.budget.begin_tick()
            self._run_requests(self.config.requests_per_tick)
        elapsed = self.config.baseline_ticks
        self.baseline_origin_per_tick = max(
            1.0, (self.origin.calls - origin_before) / elapsed
        )
        self.baseline_hit_rate = self.old_cluster.hit_rate()
        self._reset_origin_guard()
        self.controller = MigrationController(
            self.config.migration,
            baseline_origin_per_tick=self.baseline_origin_per_tick,
            baseline_capacity=self.config.baseline_capacity,
        )

    def _record(self, tick: int, metrics: TickMetrics, latencies: list[float]) -> None:
        report = TickReport(
            tick=tick,
            phase=self.controller.phase.value,
            warm_fraction=self.router.warm_fraction,
            requests=metrics.requests,
            hit_rate=metrics.hits / max(1, metrics.requests),
            error_rate=metrics.errors / max(1, metrics.requests),
            origin_calls=metrics.origin_calls,
            p99_ms=percentile(latencies, 99.0),
        )
        self.reports.append(report)

    def run_migration(self) -> None:
        if self.controller.phase is MigrationPhase.STEADY:
            self.controller.start_warmup()
        max_ticks = (
            self.config.migration.warmup_ticks
            + self.config.migration.extension_ticks
            + 5
        )
        for tick in range(1, max_ticks + 1):
            self.budget.begin_tick()
            self._apply_capacity_policy()
            self.router.set_warm_fraction(self.controller.warm_fraction)
            metrics, latencies = self._run_requests(
                self.config.requests_per_tick
            )
            self.controller.on_tick(metrics)
            self.router.set_warm_fraction(self.controller.warm_fraction)
            self._record(tick, metrics, latencies)
            if self.controller.phase in (
                MigrationPhase.CUT_OVER,
                MigrationPhase.ROLLED_BACK,
            ):
                if self.controller.phase is MigrationPhase.CUT_OVER:
                    self.router.cut_over = True
                break

    def _apply_capacity_policy(self) -> None:
        target = self.controller.extended_capacity()
        if self.new_cluster.capacity != target:
            self.new_cluster.resize(target)

    def post_cutover_ticks(self, ticks: int = 5) -> list[TickReport]:
        """交接后独立运行若干 tick，验证新集群稳态 SLO。"""
        if not self.router.cut_over:
            raise RuntimeError("cut-over has not happened")
        reports: list[TickReport] = []
        reclaimed = self.controller.reclaim_extra_capacity()
        self.new_cluster.resize(reclaimed)
        for offset in range(1, ticks + 1):
            self.budget.begin_tick()
            metrics, latencies = self._run_requests(
                self.config.requests_per_tick
            )
            report = TickReport(
                tick=self.reports[-1].tick + offset,
                phase=MigrationPhase.CUT_OVER.value,
                warm_fraction=1.0,
                requests=metrics.requests,
                hit_rate=metrics.hits / max(1, metrics.requests),
                error_rate=metrics.errors / max(1, metrics.requests),
                origin_calls=metrics.origin_calls,
                p99_ms=percentile(latencies, 99.0),
            )
            reports.append(report)
            self.reports.append(report)
        return reports

    def run(self) -> None:
        self.run_baseline()
        self.run_migration()
        if self.router.cut_over:
            self.post_cutover_ticks()
