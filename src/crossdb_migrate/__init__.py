"""Guarded cross-version database migration primitives."""

from .gates import GateReport, GateStatus, ReadLatencyGate, ShadowGate, StorageGate
from .migration import (
    CutoverReport,
    MigrationError,
    MigrationOrchestrator,
    MigrationState,
    PreflightReport,
    ValidationReport,
)
from .models import (
    FieldSpec,
    MigrationLimits,
    SchemaSpec,
    VersionIdentity,
    VersionSpec,
)
from .runtime import (
    DualWriteRouter,
    DualWriteWindow,
    DualWriteWindowStatus,
    Operation,
    ShadowStats,
    ShadowTraffic,
    Store,
    canonical,
)
from .schema import CompatibilityReport, Finding, Severity, check_compatibility
from .versions import UnknownDatabaseVersion, VersionRegistry

__all__ = [
    "CompatibilityReport",
    "CutoverReport",
    "DualWriteRouter",
    "DualWriteWindow",
    "DualWriteWindowStatus",
    "FieldSpec",
    "Finding",
    "GateReport",
    "GateStatus",
    "MigrationError",
    "MigrationLimits",
    "MigrationOrchestrator",
    "MigrationState",
    "Operation",
    "PreflightReport",
    "ReadLatencyGate",
    "SchemaSpec",
    "Severity",
    "ShadowGate",
    "ShadowStats",
    "ShadowTraffic",
    "StorageGate",
    "Store",
    "UnknownDatabaseVersion",
    "VersionIdentity",
    "VersionRegistry",
    "VersionSpec",
    "ValidationReport",
    "canonical",
    "check_compatibility",
]
