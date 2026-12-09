"""Online shard-split migration kernel.

The package provides a rollback-capable migration engine that keeps an old
and a new shard serving traffic concurrently. Every client write carries a
generation token so that writes stale at the destination are rejected, which
is the primitive that makes primary-key ownership converge exactly once.
"""

from .storage import ShardStore, StoreRecord, WriteOutcome
from .migrator import ShardMigrator, PHASES
from .audit import audit_stores, percentile, AuditReport
from .workload import LoadWorker, LoadStats, run_load

__all__ = [
    "ShardStore",
    "StoreRecord",
    "WriteOutcome",
    "ShardMigrator",
    "PHASES",
    "audit_stores",
    "percentile",
    "AuditReport",
    "LoadWorker",
    "LoadStats",
    "run_load",
]
