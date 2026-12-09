from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class FailoverState(str, Enum):
    HEALTHY = "healthy"
    WRITE_FROZEN = "write_frozen"
    CATCHING_UP = "catching_up"
    PROMOTED = "promoted"
    COMPLETE = "complete"
    ABORTED = "aborted"


class NoSafeWindow(Exception):
    """Raised when promotion cannot satisfy the write/RPO constraints."""


@dataclass(frozen=True)
class FailoverConfig:
    write_reject_budget_s: float = 8.0
    takeover_budget_s: float = 15.0
    read_p99_budget_ms: float = 200.0
    poll_interval_s: float = 0.05
    catchup_headroom_ratio: float = 0.20
    promotion_reserve_s: float = 0.50

    def __post_init__(self) -> None:
        if not 0 <= self.write_reject_budget_s <= 8:
            raise ValueError("write rejection budget must be at most 8 seconds")
        if not 0 < self.takeover_budget_s <= 15:
            raise ValueError("takeover budget must be at most 15 seconds")
        if self.takeover_budget_s < self.write_reject_budget_s:
            raise ValueError("takeover budget cannot be shorter than write budget")
        if not 0 < self.read_p99_budget_ms <= 200:
            raise ValueError("read p99 budget must be at most 200 ms")
        if self.poll_interval_s <= 0:
            raise ValueError("poll interval must be positive")
        if self.catchup_headroom_ratio < 0:
            raise ValueError("catchup headroom cannot be negative")
        if self.promotion_reserve_s < 0:
            raise ValueError("promotion reserve cannot be negative")


@dataclass(frozen=True)
class AcknowledgedWrite:
    lsn: int
    write_id: str
    cluster_id: str
    epoch: int
    acknowledged_at_s: float

    def __post_init__(self) -> None:
        if self.lsn < 0:
            raise ValueError("lsn cannot be negative")


@dataclass(frozen=True)
class ReplicaProbe:
    cluster_id: str
    applied_lsn: int
    received_lsn: int
    apply_rate_lsn_per_s: float
    read_p99_ms: float
    observed_at_s: float
    healthy: bool = True

    def __post_init__(self) -> None:
        if self.applied_lsn < 0 or self.received_lsn < 0:
            raise ValueError("replication LSNs cannot be negative")
        if self.applied_lsn > self.received_lsn:
            raise ValueError("applied LSN cannot exceed received LSN")
        if self.apply_rate_lsn_per_s < 0:
            raise ValueError("apply rate cannot be negative")
        if self.read_p99_ms < 0:
            raise ValueError("read p99 cannot be negative")


@dataclass(frozen=True)
class FenceSnapshot:
    epoch: int
    target_lsn: int


@dataclass(frozen=True)
class SafeWindow:
    target_lsn: int
    applied_lsn: int
    received_lsn: int
    lag_lsn: int
    estimated_catchup_s: float
    write_deadline_at_s: float
    takeover_deadline_at_s: float


@dataclass(frozen=True)
class FailoverResult:
    success: bool
    state: FailoverState
    reason: str
    epoch: int
    target_lsn: int
    standby_applied_lsn: int
    standby_received_lsn: int
    initial_lag_lsn: int
    safe_window: SafeWindow | None
    started_at_s: float
    finished_at_s: float
    duration_s: float
    write_rejection_s: float
    read_p99_ms: float | None
    lost_acknowledged_writes: int
    dual_primary_writes: int
    blocked_stale_writes: int
