"""Replication-aware failover takeover primitives."""

from .authority import DurableWriteLedger, WriteAuthority
from .controller import FailoverController
from .models import (
    AcknowledgedWrite,
    FailoverConfig,
    FailoverResult,
    FailoverState,
    FenceSnapshot,
    NoSafeWindow,
    ReplicaProbe,
    SafeWindow,
)
from .planner import SafeWindowPlanner

__all__ = [
    "AcknowledgedWrite",
    "DurableWriteLedger",
    "FailoverConfig",
    "FailoverController",
    "FailoverResult",
    "FailoverState",
    "FenceSnapshot",
    "NoSafeWindow",
    "ReplicaProbe",
    "SafeWindow",
    "SafeWindowPlanner",
    "WriteAuthority",
]

