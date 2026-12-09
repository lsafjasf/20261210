"""路由迁移领域的基础类型定义。"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable


class GenState(str, Enum):
    """新代际实例在迁移生命周期中的状态。"""

    IDLE = "idle"
    SHADOW = "shadow"
    RAMPING = "ramping"
    PROMOTED = "promoted"
    ROLLED_BACK = "rolled_back"
    ABORTED = "aborted"


Handler = Callable[[Any], Any]


@dataclass(frozen=True)
class Instance:
    """一个可处理请求的路由实例。

    generation 为代际编号，数值越大代表越新的代际。
    handler 为实际业务处理函数，失败时应抛出异常。
    """

    instance_id: str
    generation: int
    handler: Handler
    weight: int = 1
    tags: frozenset[str] = field(default_factory=frozenset)


@dataclass(frozen=True)
class RouteRequest:
    """一次路由请求。

    key 用于放量阶段的确定性哈希选路，保证同一 key 在相同放量比例下
    稳定命中同一代际；dedupe_key 非空时参与重复任务去重。
    """

    key: str
    payload: Any = None
    dedupe_key: str | None = None


@dataclass(frozen=True)
class RouteDecision:
    """路由决策结果，便于审计与回放。"""

    target_id: str
    generation: int
    shadowed: bool
    queued_ms: float
    reason: str


@dataclass(frozen=True)
class MigrationConfig:
    """迁移过程的全局配置与 SLA 阈值。"""

    ramp_percent: int = 0
    convergence_timeout_s: float = 5.0
    queue_capacity: int = 1024
    acquire_timeout_s: float = 2.0
    normal_p99_limit_ms: float = 200.0
    dedupe_cache_size: int = 4096
    max_misroutes: int = 0

    def __post_init__(self) -> None:
        if not 0 <= self.ramp_percent <= 100:
            raise ValueError("ramp_percent 必须在 [0, 100] 区间")
        if self.convergence_timeout_s <= 0:
            raise ValueError("convergence_timeout_s 必须为正数")
        if self.queue_capacity <= 0:
            raise ValueError("queue_capacity 必须为正整数")
        if self.acquire_timeout_s <= 0:
            raise ValueError("acquire_timeout_s 必须为正数")
        if self.normal_p99_limit_ms <= 0:
            raise ValueError("normal_p99_limit_ms 必须为正数")
        if self.dedupe_cache_size <= 0:
            raise ValueError("dedupe_cache_size 必须为正整数")
