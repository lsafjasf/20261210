"""Core enums, records, and error types for signal-storm mode."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class TaskStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    DONE = "done"
    FAILED = "failed"


class ControlKind(str, Enum):
    PAUSE = "pause"
    RESUME = "resume"
    TERMINATE = "terminate"


class Lifecycle(str, Enum):
    OFF = "off"
    ACTIVE = "active"
    STOPPING = "stopping"
    CLOSED = "closed"


class ControlGate(str, Enum):
    """Dispatch gate applied by the latest non-duplicate control signal."""

    RUNNING = "running"
    PAUSED = "paused"
    TERMINATED = "terminated"


class StormError(RuntimeError):
    """Base class for signal-storm mode errors."""


class StormInactiveError(StormError):
    """Raised when an operation is attempted while the mode is off/closed."""


class RejectedError(StormError):
    """Raised when bounded admission refuses a new task."""

    def __init__(
        self,
        task_id: str,
        reason: str,
        retryable: bool = True,
        detail: str | None = None,
    ):
        message = f"task {task_id!r} rejected: {reason}"
        if detail:
            message = f"{message} ({detail})"
        super().__init__(message)
        self.task_id = task_id
        self.reason = reason
        self.retryable = retryable
        self.detail = detail


class DuplicateTaskError(StormError):
    """Raised when a task ID is reused with a different payload."""


class StormConvergenceError(StormError):
    """Raised when accepted work does not settle within the deadline."""


@dataclass
class TaskRecord:
    task_id: str
    payload: Any
    created_ns: int
    admitted_ns: int
    status: TaskStatus = TaskStatus.PENDING
    started_ns: int | None = None
    finished_ns: int | None = None
    worker_id: int | None = None
    attempts: int = 0
    executions: int = 0
    result: Any = None
    error: str | None = None

    @property
    def queue_wait_ns(self) -> int | None:
        if self.started_ns is None:
            return None
        return self.started_ns - self.admitted_ns

    @property
    def execution_ns(self) -> int | None:
        if self.started_ns is None or self.finished_ns is None:
            return None
        return self.finished_ns - self.started_ns

    @property
    def end_to_end_ns(self) -> int | None:
        if self.finished_ns is None:
            return None
        return self.finished_ns - self.admitted_ns


@dataclass(frozen=True)
class SignalRecord:
    signal_id: str
    kind: ControlKind
    sequence: int
    received_ns: int
    applied_ns: int
    gate_before: ControlGate
    gate_after: ControlGate
    duplicate: bool = False

    @property
    def apply_latency_ns(self) -> int:
        return self.applied_ns - self.received_ns


@dataclass
class MetricsSnapshot:
    submit_calls: int = 0
    accepted_new: int = 0
    idempotent_replays: int = 0
    duplicate_conflicts: int = 0
    rejected: int = 0
    rejected_capacity: int = 0
    rejected_inactive: int = 0
    rejected_timeout: int = 0
    signals_calls: int = 0
    signals_applied: int = 0
    duplicate_signals: int = 0
    tasks_completed: int = 0
    tasks_failed: int = 0
    admission_ms_p99: float = 0.0
    signal_apply_ms_p99: float = 0.0
    queue_wait_ms_p99: float = 0.0
    execution_ms_p99: float = 0.0
    end_to_end_ms_p99: float = 0.0
    admission_ms_max: float = 0.0
    end_to_end_ms_max: float = 0.0

    @property
    def rejection_ratio(self) -> float:
        if self.submit_calls == 0:
            return 0.0
        return self.rejected / self.submit_calls

    def as_dict(self) -> dict[str, Any]:
        data = self.__dict__.copy()
        data["rejection_ratio"] = self.rejection_ratio
        return data


@dataclass
class CloseReport:
    elapsed_s: float
    converged: bool
    accepted_new: int
    tasks_completed: int
    tasks_failed: int
    rejected: int
    signals_applied: int
    signals_duplicate: int
    final_lifecycle: Lifecycle
    final_gate: ControlGate

    def as_dict(self) -> dict[str, Any]:
        return {
            "elapsed_s": self.elapsed_s,
            "converged": self.converged,
            "accepted_new": self.accepted_new,
            "tasks_completed": self.tasks_completed,
            "tasks_failed": self.tasks_failed,
            "rejected": self.rejected,
            "signals_applied": self.signals_applied,
            "signals_duplicate": self.signals_duplicate,
            "final_lifecycle": self.final_lifecycle.value,
            "final_gate": self.final_gate.value,
        }
