"""Two-instance session storage migration with idempotent cutover and rollback."""

from __future__ import annotations

from .memory import MemoryMeter, read_rss_bytes
from .metrics import Metrics, LatencyStats
from .models import (
    LIMIT_MEMORY_BYTES,
    LIMIT_ROLLBACK_READ_S,
    LIMIT_SWITCH_S,
    RETENTION_DELAY_S,
    LoginRequest,
    LoginOutcome,
    MigrationPhase,
    Operation,
    SessionRecord,
    Snapshot,
    canonical_json,
    checksum,
    deterministic_id,
)
from .retention import RetentionQueue, ReapedBatch
from .store import SessionStore
from .transport import InProcessTransport, TransportError
from .migration import MigrationCoordinator, MigrationResult
from .workload import WorkloadConfig, WorkloadReport, run_workload_case

__all__ = [
    "LIMIT_MEMORY_BYTES",
    "LIMIT_ROLLBACK_READ_S",
    "LIMIT_SWITCH_S",
    "RETENTION_DELAY_S",
    "LoginRequest",
    "LoginOutcome",
    "MigrationPhase",
    "MemoryMeter",
    "Metrics",
    "LatencyStats",
    "Operation",
    "ReapedBatch",
    "RetentionQueue",
    "SessionRecord",
    "SessionStore",
    "Snapshot",
    "InProcessTransport",
    "TransportError",
    "MigrationCoordinator",
    "MigrationResult",
    "WorkloadConfig",
    "WorkloadReport",
    "run_workload_case",
    "run_memory_retention_case",
    "run_suite",
    "main",
    "canonical_json",
    "checksum",
    "deterministic_id",
    "read_rss_bytes",
]

__version__ = "1.0.0"


def __getattr__(name: str):
    if name in {"main", "run_memory_retention_case", "run_suite"}:
        from . import benchmark

        return getattr(benchmark, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
