"""Failure-visibility persistent write engine.

The package guarantees that a write whose underlying flush/fsync fails is
never acknowledged as successful: the failure is attributed to the exact
write id, surfaced to the client as :class:`CommitFailed`, and recorded as a
durable :class:`FaultEvent`. While the store is degraded (fault detected but
not yet repaired) new writes are rejected with :class:`WriteRejected`.
"""

from .errors import (
    CommitFailed,
    FailVisError,
    FlushError,
    StoreClosedError,
    WriteRejected,
)
from .events import FaultEvent
from .journal import DurableJournal
from .monitor import FaultMonitor
from .store import CommitAck, PersistentStore
from .baseline import BaselineStore

__all__ = [
    "FailVisError",
    "CommitFailed",
    "WriteRejected",
    "FlushError",
    "StoreClosedError",
    "FaultEvent",
    "DurableJournal",
    "FaultMonitor",
    "CommitAck",
    "PersistentStore",
    "BaselineStore",
]
