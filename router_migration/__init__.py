"""代际路由实例迁移组件。

提供路由实例代际预演（shadow）、按比例渐进放量、原子切流与快速回退能力，
并内建收敛时延、错误路由、重复任务与 p99 延迟的 SLA 度量。
"""

from router_migration.metrics import MetricsRegistry, SlaReport
from router_migration.policy import RolloutDecision, RolloutPolicy, RolloutStage
from router_migration.router import (
    DualGenerationRouter,
    RouterUnavailableError,
    RoutingTable,
)
from router_migration.types import (
    GenState,
    Instance,
    MigrationConfig,
    RouteDecision,
    RouteRequest,
)

__all__ = [
    "DualGenerationRouter",
    "GenState",
    "Instance",
    "MetricsRegistry",
    "MigrationConfig",
    "RouteDecision",
    "RouteRequest",
    "RouterUnavailableError",
    "RolloutDecision",
    "RolloutPolicy",
    "RolloutStage",
    "RoutingTable",
    "SlaReport",
]
