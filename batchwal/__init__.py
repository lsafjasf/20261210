"""Crash-consistent batch commit log with replayable LSN boundaries."""

from .errors import (
    BatchWalError,
    CorruptLogError,
    DuplicateLSNError,
    FrameFormatError,
    PayloadTooLargeError,
    SimulatedPowerLoss,
    StorageFault,
    WalClosedError,
)
from .log import BatchCommitLog, CommitAck
from .group import GroupCommitLog
from .recovery import ReplayReport, RecoveredRecord, recover_directory, replay_directory
from .storage import (
    FaultConfig,
    FaultyDisk,
    FaultyStorage,
    OsStorage,
)

__all__ = [
    "BatchCommitLog",
    "CommitAck",
    "GroupCommitLog",
    "BatchWalError",
    "CorruptLogError",
    "DuplicateLSNError",
    "FrameFormatError",
    "PayloadTooLargeError",
    "SimulatedPowerLoss",
    "StorageFault",
    "WalClosedError",
    "ReplayReport",
    "RecoveredRecord",
    "recover_directory",
    "replay_directory",
    "FaultConfig",
    "FaultyDisk",
    "FaultyStorage",
    "OsStorage",
]

__version__ = "1.0.0"
