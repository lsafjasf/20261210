"""Typed errors for the crash-consistent batch WAL."""

from __future__ import annotations


class BatchWalError(Exception):
    """Base class for batch WAL failures."""


class FrameFormatError(BatchWalError):
    """A frame header, length, or payload is structurally invalid."""


class CorruptLogError(BatchWalError):
    """The durable log contains an unrecoverable consistency conflict."""


class DuplicateLSNError(CorruptLogError):
    """The same LSN appears with incompatible record content."""

    def __init__(self, lsn: int, existing: bytes, incoming: bytes) -> None:
        self.lsn = lsn
        self.existing = existing
        self.incoming = incoming
        super().__init__(f"duplicate LSN {lsn} has conflicting payloads")


class WalClosedError(BatchWalError):
    """An operation was attempted on a closed log."""


class StorageFault(BatchWalError):
    """A simulated storage fault was injected."""


class SimulatedPowerLoss(StorageFault):
    """The fault disk lost volatile state at an injected power boundary."""


class PayloadTooLargeError(BatchWalError):
    """A batch or frame exceeds the configured safety limit."""
