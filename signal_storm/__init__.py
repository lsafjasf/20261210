"""Explicit signal-storm operating mode with exactly-once task settlement."""

from .controller import CloseReport, SignalStormMode, TaskHandle
from .metrics import PercentileTracker
from .types import (
    ControlGate,
    ControlKind,
    DuplicateTaskError,
    Lifecycle,
    MetricsSnapshot,
    RejectedError,
    SignalRecord,
    StormConvergenceError,
    StormError,
    StormInactiveError,
    TaskRecord,
    TaskStatus,
)

__all__ = [
    "CloseReport",
    "ControlGate",
    "ControlKind",
    "DuplicateTaskError",
    "Lifecycle",
    "MetricsSnapshot",
    "PercentileTracker",
    "RejectedError",
    "SignalRecord",
    "SignalStormMode",
    "StormConvergenceError",
    "StormError",
    "StormInactiveError",
    "TaskHandle",
    "TaskRecord",
    "TaskStatus",
]

__version__ = "1.0.0"
