"""Error types for DPISO dictionary-page isolation.

The recovery path is fail-closed: a page that cannot be authenticated or
decoded is quarantined.  Error pages never produce payload bytes on the
read path.
"""

from __future__ import annotations


class DPIsolError(Exception):
    """Base class for all DPISO failures."""


class FormatError(DPIsolError):
    """The archive or a page header is structurally invalid."""


class PageIntegrityError(DPIsolError):
    """A page failed its header or payload integrity check."""

    def __init__(
        self,
        page_id: int | None,
        reason: str,
        *,
        header_valid: bool | None = None,
        payload_crc_ok: bool | None = None,
    ) -> None:
        super().__init__(f"page {page_id} is unsafe: {reason}")
        self.page_id = page_id
        self.reason = reason
        self.header_valid = header_valid
        self.payload_crc_ok = payload_crc_ok


class HeaderCorruptionError(PageIntegrityError):
    def __init__(self, page_id: int | None, reason: str = "page header CRC mismatch") -> None:
        super().__init__(page_id, reason, header_valid=False, payload_crc_ok=None)


class PayloadCorruptionError(PageIntegrityError):
    def __init__(self, page_id: int, reason: str = "payload CRC mismatch") -> None:
        super().__init__(page_id, reason, header_valid=True, payload_crc_ok=False)


class DependencyUnsafeError(DPIsolError):
    """A page cannot be decoded because one of its dependencies is unsafe."""

    def __init__(self, page_id: int, blocked_by: int, reason: str) -> None:
        super().__init__(f"dependency page {blocked_by} is unsafe: {reason}")
        self.page_id = page_id
        self.blocked_by = blocked_by
        self.reason = reason


class LogicalVerificationError(DPIsolError):
    """Decoded output did not match the page's logical SHA-256."""


class ReferenceDecodeError(DPIsolError):
    """A compact reference token cannot be expanded safely."""


class RecoveryCancelled(DPIsolError):
    """Raised when a cooperative cancellation request reaches a checkpoint."""


class CheckpointError(DPIsolError):
    """A checkpoint or atomic output record is corrupt or inconsistent."""
