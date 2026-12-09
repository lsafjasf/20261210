"""渐进放量策略与自动推进/回退判定。"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from enum import Enum

from router_migration.metrics import SlaReport


class RolloutDecision(str, Enum):
    """基于当前 SLA 对下一步放量动作的判定。"""

    ADVANCE = "advance"
    HOLD = "hold"
    ROLLBACK = "rollback"
    COMPLETE = "complete"


@dataclass(frozen=True)
class RolloutStage:
    """单个放量阶段：至少观察多少请求、持续多久、目标放量百分比。"""

    percent: int
    min_samples: int
    hold_seconds: float

    def __post_init__(self) -> None:
        if not 0 <= self.percent <= 100:
            raise ValueError("percent 必须在 [0, 100] 区间")
        if self.min_samples < 0:
            raise ValueError("min_samples 不能为负")
        if self.hold_seconds < 0:
            raise ValueError("hold_seconds 不能为负")


def select_generation(key: str, ramp_percent: int) -> int:
    """根据 key 的稳定哈希决定走新代际(1)还是旧代际(0)。

    同一 key 在同一 ramp_percent 下结果恒定，避免放量期间请求在两代际间
    来回漂移；放量比例提高只会单向扩大新代际覆盖的 key 集合。
    """
    if ramp_percent <= 0:
        return 0
    if ramp_percent >= 100:
        return 1
    digest = hashlib.blake2b(key.encode("utf-8"), digest_size=8).digest()
    bucket = int.from_bytes(digest, "big") % 100
    return 1 if bucket < ramp_percent else 0


DEFAULT_PLAN: tuple[RolloutStage, ...] = (
    RolloutStage(1, 200, 0.0),
    RolloutStage(5, 500, 0.0),
    RolloutStage(25, 1000, 0.0),
    RolloutStage(50, 2000, 0.0),
    RolloutStage(100, 2000, 0.0),
)


class RolloutPolicy:
    """根据阶段计划与实时 SLA 决定推进、保持还是回退。"""

    def __init__(
        self,
        plan: tuple[RolloutStage, ...] = DEFAULT_PLAN,
        p99_limit_ms: float = 200.0,
        max_error_rate: float = 0.0,
    ) -> None:
        if not plan:
            raise ValueError("放量计划不能为空")
        percents = [stage.percent for stage in plan]
        if percents != sorted(percents) or percents[-1] != 100:
            raise ValueError("放量计划必须按百分比递增且以 100% 收尾")
        self._plan = plan
        self._p99_limit_ms = p99_limit_ms
        self._max_error_rate = max_error_rate

    @property
    def plan(self) -> tuple[RolloutStage, ...]:
        return self._plan

    def stage_at(self, percent: int) -> RolloutStage:
        for stage in self._plan:
            if stage.percent == percent:
                return stage
        raise KeyError(f"放量计划中不存在 {percent}% 阶段")

    def next_stage(self, current: RolloutStage) -> RolloutStage | None:
        index = self._plan.index(current)
        if index + 1 >= len(self._plan):
            return None
        return self._plan[index + 1]

    def evaluate(self, stage: RolloutStage, report: SlaReport, elapsed_s: float) -> RolloutDecision:
        """任何错误路由/重复/p99 超标都立即回退；样本与观察时长不足则保持。"""
        error_rate = report.errors / report.total if report.total else 0.0
        if (
            report.misroutes > 0
            or report.duplicates > 0
            or error_rate > self._max_error_rate
            or (
                report.normal_p99_ms is not None
                and report.normal_p99_ms > self._p99_limit_ms
            )
        ):
            return RolloutDecision.ROLLBACK
        if report.total < stage.min_samples or elapsed_s < stage.hold_seconds:
            return RolloutDecision.HOLD
        if stage.percent >= 100:
            return RolloutDecision.COMPLETE
        return RolloutDecision.ADVANCE

    def rollback_steps(self, current_percent: int) -> tuple[int, ...]:
        """快速回退阶梯：沿已放量百分比逐级降到 0，调用方应原子切换。"""
        percents = sorted((stage.percent for stage in self._plan), reverse=True)
        steps = [percent for percent in percents if percent < current_percent]
        steps.append(0)
        return tuple(dict.fromkeys(steps))
