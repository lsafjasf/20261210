"""迁移阶段机与交接门禁。"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum

from .latency import percentile


class MigrationPhase(str, Enum):
    STEADY = "steady"
    WARMING = "warming"
    CUT_OVER = "cut_over"
    ROLLED_BACK = "rolled_back"


@dataclass
class TickMetrics:
    requests: int = 0
    hits: int = 0
    new_direct_hits: int = 0
    errors: int = 0
    origin_calls: int = 0
    latencies_ms: tuple[float, ...] = ()


@dataclass
class GateResult:
    passed: bool
    reasons: tuple[str, ...]
    error_rate: float
    hit_rate: float
    new_direct_hit_rate: float
    p99_ms: float
    origin_multiple: float


@dataclass
class MigrationConfig:
    warmup_ticks: int = 60
    extension_ticks: int = 10
    gate_window_ticks: int = 10
    ramp_step: float = 0.1
    target_hit_rate: float = 0.70
    max_p99_ms: float = 150.0
    max_origin_multiple: float = 2.0
    extra_capacity_ratio: float = 0.25


class MigrationController:
    """根据滚动窗口指标驱动预热、门禁与交接。"""

    def __init__(
        self,
        config: MigrationConfig,
        baseline_origin_per_tick: float,
        baseline_capacity: int,
    ) -> None:
        self.config = config
        self.baseline_origin_per_tick = baseline_origin_per_tick
        self.baseline_capacity = baseline_capacity
        self.phase = MigrationPhase.STEADY
        self.tick = 0
        self.warm_fraction = 0.0
        self.extension_used = False
        self.extra_capacity_used = False
        self.last_gate: GateResult | None = None
        self._history: list[TickMetrics] = []

    def start_warmup(self) -> None:
        if self.phase is not MigrationPhase.STEADY:
            raise RuntimeError("warmup can only start from steady phase")
        self.phase = MigrationPhase.WARMING
        self.tick = 0
        self.warm_fraction = self.config.ramp_step

    def on_tick(self, metrics: TickMetrics) -> None:
        self._history.append(metrics)
        cutoff = len(self._history) - self.config.gate_window_ticks
        if cutoff > 0:
            del self._history[:cutoff]
        if self.phase is MigrationPhase.WARMING:
            self._advance_warmup()

    def _advance_warmup(self) -> None:
        self.tick += 1
        cfg = self.config
        deadline = cfg.warmup_ticks + (
            cfg.extension_ticks if self.extension_used else 0
        )
        if self.tick >= deadline:
            gate = self.evaluate_gate()
            if gate.passed:
                self._cut_over()
            else:
                self.phase = MigrationPhase.ROLLED_BACK
            return
        if self.tick < cfg.warmup_ticks:
            self.warm_fraction = min(
                1.0,
                cfg.ramp_step
                * (1 + self.tick // max(1, cfg.warmup_ticks // 10)),
            )
            return
        if not self.extension_used:
            self.extension_used = True
            self.warm_fraction = 1.0
            return
        self.warm_fraction = 1.0

    def request_extension(self) -> bool:
        """预热不足时延长 10 分钟（tick）并启用 +25% 额外空间。"""
        if self.phase is not MigrationPhase.WARMING or self.extension_used:
            return False
        self.extension_used = True
        self.extra_capacity_used = True
        return True

    def extended_capacity(self) -> int:
        if not self.extra_capacity_used:
            return self.baseline_capacity
        return int(self.baseline_capacity * (1 + self.config.extra_capacity_ratio))

    def evaluate_gate(self) -> GateResult:
        window = self._history
        requests = sum(item.requests for item in window)
        hits = sum(item.hits for item in window)
        new_direct_hits = sum(item.new_direct_hits for item in window)
        errors = sum(item.errors for item in window)
        origin_calls = sum(item.origin_calls for item in window)
        latencies = [
            value
            for item in window
            for value in item.latencies_ms
        ]
        error_rate = errors / requests if requests else 1.0
        hit_rate = hits / requests if requests else 0.0
        new_direct_hit_rate = new_direct_hits / requests if requests else 0.0
        p99 = percentile(latencies, 99.0) if latencies else float("inf")
        ticks = max(1, len(window))
        origin_multiple = (
            origin_calls / ticks
        ) / self.baseline_origin_per_tick

        reasons: list[str] = []
        if errors != 0:
            reasons.append(f"error hits must be zero, got {errors}")
        if hit_rate < self.config.target_hit_rate:
            reasons.append(
                f"hit rate {hit_rate:.1%} below {self.config.target_hit_rate:.0%}"
            )
        if new_direct_hit_rate < self.config.target_hit_rate:
            reasons.append(
                "new cluster direct hit rate "
                f"{new_direct_hit_rate:.1%} below "
                f"{self.config.target_hit_rate:.0%}"
            )
        if p99 > self.config.max_p99_ms:
            reasons.append(f"p99 {p99:.1f}ms exceeds {self.config.max_p99_ms}ms")
        if origin_multiple > self.config.max_origin_multiple:
            reasons.append(
                f"origin traffic {origin_multiple:.2f}x exceeds "
                f"{self.config.max_origin_multiple:.1f}x baseline"
            )
        result = GateResult(
            passed=not reasons,
            reasons=tuple(reasons),
            error_rate=error_rate,
            hit_rate=hit_rate,
            new_direct_hit_rate=new_direct_hit_rate,
            p99_ms=p99,
            origin_multiple=origin_multiple,
        )
        self.last_gate = result
        return result

    def _cut_over(self) -> None:
        self.phase = MigrationPhase.CUT_OVER
        self.warm_fraction = 1.0

    def reclaim_extra_capacity(self) -> int:
        """交接完成后回收预热期的额外空间。"""
        self.extra_capacity_used = False
        return self.baseline_capacity
