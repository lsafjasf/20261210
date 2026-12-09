"""Database switch-mode core: connections, lease fences, request migration."""

from __future__ import annotations

from .connections import Connection, ConnectionPool, PoolSnapshot
from .controller import DatabaseSwitcher, RequestRecord
from .database import CommitFence, Database
from .leases import Lease, LeaseManager
from .types import (
    ConnectionState,
    LeaseError,
    LeaseReuseError,
    LeaseState,
    Phase,
    QueueTimeoutError,
    Receipt,
    RequestObservation,
    RequestState,
    StaleGenerationError,
    SwitchError,
    SwitchLimits,
    SwitchReport,
)

__all__ = [
    "CommitFence",
    "Connection",
    "ConnectionPool",
    "ConnectionState",
    "Database",
    "DatabaseSwitcher",
    "Lease",
    "LeaseError",
    "LeaseManager",
    "LeaseReuseError",
    "LeaseState",
    "Phase",
    "PoolSnapshot",
    "QueueTimeoutError",
    "Receipt",
    "RequestObservation",
    "RequestRecord",
    "RequestState",
    "StaleGenerationError",
    "SwitchError",
    "SwitchLimits",
    "SwitchReport",
]
