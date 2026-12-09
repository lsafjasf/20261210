"""Multi-stage checkpoint and crash-safe group recovery.

The public API is intentionally small:

* :class:`CheckpointStore` implements atomic checkpoint files and an
  append-only, fsynced effect journal.
* :class:`GroupProcessor` runs ordered stages for contiguous groups and only
  advances the committed position after every stage in a group is durable.
* :class:`IdempotentEffectSink` is the reference side-effect target used by
  tests and the acceptance harness.
"""

from .checkpoint import (
    CheckpointCorrupt,
    CheckpointError,
    CheckpointState,
    CheckpointStore,
    PendingGroup,
    atomic_write_bytes,
    fsync_directory,
)
from .processor import (
    CancelRequested,
    CancelToken,
    GroupDefinition,
    GroupProcessor,
    RecoveryBudgetExceeded,
    RecoveryReport,
    SimulatedPowerLoss,
    StageContext,
    StageOutcome,
)
from .sink import DurableEffectSink, EffectConflict, EffectRecord, InMemoryEffectSink

__all__ = [
    "CancelRequested",
    "CancelToken",
    "CheckpointError",
    "CheckpointCorrupt",
    "CheckpointStore",
    "CheckpointState",
    "DurableEffectSink",
    "EffectConflict",
    "EffectRecord",
    "GroupDefinition",
    "GroupProcessor",
    "InMemoryEffectSink",
    "PendingGroup",
    "RecoveryBudgetExceeded",
    "RecoveryReport",
    "SimulatedPowerLoss",
    "StageContext",
    "StageOutcome",
    "atomic_write_bytes",
    "fsync_directory",
]
