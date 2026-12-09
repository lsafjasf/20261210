"""DPISO dictionary-page error isolation and bounded-memory recovery."""

from __future__ import annotations

from .archive import Archive, DictionaryLayout
from .codec import MaterializedPage, materialize_logical_page
from .errors import (
    CheckpointError,
    DPIsolError,
    DependencyUnsafeError,
    FormatError,
    HeaderCorruptionError,
    LogicalVerificationError,
    PageIntegrityError,
    PayloadCorruptionError,
    ReferenceDecodeError,
    RecoveryCancelled,
)
from .planner import IsolationPlanner, PageReport, Plan
from .runner import RecoveryConfig, RecoveryResult, RecoveryRunner
from .store import RecoveryStore

__version__ = "1.0.0"

__all__ = [
    "Archive",
    "DictionaryLayout",
    "MaterializedPage",
    "materialize_logical_page",
    "DPIsolError",
    "FormatError",
    "PageIntegrityError",
    "HeaderCorruptionError",
    "PayloadCorruptionError",
    "DependencyUnsafeError",
    "LogicalVerificationError",
    "ReferenceDecodeError",
    "RecoveryCancelled",
    "CheckpointError",
    "IsolationPlanner",
    "PageReport",
    "Plan",
    "RecoveryConfig",
    "RecoveryResult",
    "RecoveryRunner",
    "RecoveryStore",
    "__version__",
]
