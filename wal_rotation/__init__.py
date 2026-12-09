"""Online rolling WAL segment rotation for local storage engines."""

from .errors import (
    PayloadTooLargeError,
    WalClosedError,
    WalCorruptionError,
    WalLockError,
    WalRotationError,
)
from .frame import Record, scan_segment
from .metrics import CpuPeakSampler, percentile
from .recovery import RecoveryReport, recover_root
from .tail import TailFollower
from .wal import RotationReport, WalRoller

__all__ = [
    "CpuPeakSampler",
    "PayloadTooLargeError",
    "Record",
    "RecoveryReport",
    "RotationReport",
    "TailFollower",
    "WalClosedError",
    "WalCorruptionError",
    "WalLockError",
    "WalRoller",
    "WalRotationError",
    "percentile",
    "recover_root",
    "scan_segment",
]

__version__ = "1.0.0"
