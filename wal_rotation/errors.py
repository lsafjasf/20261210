"""Exception types for online WAL segment rotation."""

from __future__ import annotations


class WalRotationError(RuntimeError):
    """Base class for WAL rotation failures."""


class WalLockError(WalRotationError):
    """Another process already owns the WAL directory lock."""


class WalClosedError(WalRotationError):
    """An operation was attempted on a closed WAL."""


class WalCorruptionError(WalRotationError):
    """Recovery found an untrusted or discontinuous WAL prefix."""


class PayloadTooLargeError(WalRotationError):
    """The record payload exceeds the configured frame limit."""
