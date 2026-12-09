"""Shared contracts for the database switch-mode prototype.

The numeric ceilings in :class:`SwitchLimits` are the approved SLO budgets.
They are frozen at construction time so a running switch cannot widen a budget
by mutating the limit object.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class SwitchError(RuntimeError):
    """Base error for rejected switch-mode operations."""


class QueueTimeoutError(SwitchError):
    """A request waited longer than its bounded switch queue budget."""


class LeaseError(SwitchError):
    """A lease lifecycle transition is invalid."""


class LeaseReuseError(LeaseError):
    """An old lease was reused before its release was confirmed."""


class StaleGenerationError(SwitchError):
    """A write reached a database after that generation lost write authority."""


@dataclass(frozen=True, slots=True)
class SwitchLimits:
    """Hard SLO budgets. Defaults are the approved production ceilings."""

    max_failure_ratio: float = 0.001
    max_switch_seconds: float = 5.0
    max_queue_seconds: float = 1.0
    min_throughput_ratio: float = 0.80
    drain_timeout_seconds: float = 0.80

    def __post_init__(self) -> None:
        if not 0.0 <= self.max_failure_ratio <= 0.001:
            raise ValueError("max_failure_ratio must be <= 0.1%")
        if not 0.0 < self.max_switch_seconds <= 5.0:
            raise ValueError("max_switch_seconds must be in (0, 5]")
        if not 0.0 < self.max_queue_seconds <= 1.0:
            raise ValueError("max_queue_seconds must be in (0, 1]")
        if not 0.80 <= self.min_throughput_ratio <= 1.0:
            raise ValueError("min_throughput_ratio must be in [0.80, 1]")
        if not 0.0 < self.drain_timeout_seconds <= self.max_queue_seconds:
            raise ValueError("drain timeout must not exceed the queue budget")


class Phase(str, Enum):
    NORMAL_OLD = "NORMAL_OLD"
    PREPARING = "PREPARING"
    DRAINING = "DRAINING"
    COMMITTING = "COMMITTING"
    STABLE_NEW = "STABLE_NEW"
    ROLLING_BACK = "ROLLING_BACK"
    STABLE_OLD = "STABLE_OLD"


class ConnectionState(str, Enum):
    READY = "READY"
    IN_USE = "IN_USE"
    DRAINING = "DRAINING"
    RELEASE_PENDING = "RELEASE_PENDING"
    CLOSED = "CLOSED"


class LeaseState(str, Enum):
    ISSUED = "ISSUED"
    RELEASE_PENDING = "RELEASE_PENDING"
    RELEASED = "RELEASED"
    MIGRATED = "MIGRATED"


class RequestState(str, Enum):
    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    COMMITTED = "COMMITTED"
    FAILED = "FAILED"


@dataclass(frozen=True, slots=True)
class Receipt:
    request_id: str
    value: str
    generation: int
    epoch: int


@dataclass(frozen=True, slots=True)
class RequestObservation:
    request_id: str
    arrival_at: float
    committed_at: float
    generation: int
    queue_wait: float
    attempts: int
    migrated: bool


@dataclass(frozen=True, slots=True)
class SwitchReport:
    switched: bool
    recovered: bool
    elapsed_seconds: float
    old_generation: int
    new_generation: int
    old_connections_retired: int
    new_connections_ready: int
    leases_released: int
    leases_migrated: int
    requests_migrated: int
    max_queue_wait: float
    failure_reason: str | None = None
