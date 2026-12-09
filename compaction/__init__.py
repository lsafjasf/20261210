"""Crash-safe, resumable LSM-style compaction primitives."""

from .config import CompactionConfig, CompactionResult
from .engine import Compactor
from .errors import (
    CompactionError,
    ConcurrentCompactionError,
    CorruptStoreError,
    MemoryBudgetError,
    MissingSegmentError,
    StaleSnapshotError,
)
from .model import Manifest, Record, SegmentRef
from .storage import Store, Snapshot

__all__ = [
    "CompactionConfig",
    "CompactionError",
    "CompactionResult",
    "Compactor",
    "ConcurrentCompactionError",
    "CorruptStoreError",
    "Manifest",
    "MemoryBudgetError",
    "MissingSegmentError",
    "Record",
    "SegmentRef",
    "Snapshot",
    "StaleSnapshotError",
    "Store",
]
