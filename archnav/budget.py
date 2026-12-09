"""Bounded temporary-space accounting for recovery operations.

Recovery in local-navigation mode is streaming and must never spill more
temporary data than the configured fraction of the archive size (default
10%).  Every sidecar byte (rebuilt index records, spill files) is reserved up
front through :class:`TempBudget`; exceeding the cap raises
:class:`TempBudgetExceeded` instead of silently growing disk usage.
"""

from __future__ import annotations

import os


class TempBudgetExceeded(RuntimeError):
    """Raised when a recovery operation would exceed its temp-space cap."""


class TempBudget:
    """Tracks cumulative temporary bytes against a hard byte budget."""

    def __init__(self, limit_bytes: int):
        if limit_bytes < 0:
            raise ValueError("temp budget limit must be non-negative")
        self._limit = int(limit_bytes)
        self._used = 0
        self._peak = 0

    @classmethod
    def for_archive(
        cls, archive_size: int, max_fraction: float = 0.10
    ) -> "TempBudget":
        """Create a budget capped at ``max_fraction`` of the archive size."""

        if not 0 <= max_fraction <= 1:
            raise ValueError("max_fraction must be within [0, 1]")
        return cls(max(1, int(archive_size * max_fraction)))

    @property
    def limit(self) -> int:
        return self._limit

    @property
    def used(self) -> int:
        return self._used

    @property
    def peak(self) -> int:
        return self._peak

    @property
    def remaining(self) -> int:
        return self._limit - self._used

    def reserve(self, num_bytes: int) -> None:
        """Reserve ``num_bytes`` or raise if the budget would be exceeded."""

        if num_bytes < 0:
            raise ValueError("cannot reserve a negative amount")
        projected = self._used + num_bytes
        if projected > self._limit:
            raise TempBudgetExceeded(
                f"temp budget exceeded: need {num_bytes} more bytes, "
                f"{self._used}/{self._limit} already used "
                f"(would reach {projected})"
            )
        self._used = projected
        if self._used > self._peak:
            self._peak = self._used

    def release(self, num_bytes: int) -> None:
        """Return previously reserved bytes to the budget."""

        if num_bytes < 0 or num_bytes > self._used:
            raise ValueError("invalid release amount")
        self._used -= num_bytes

    def fraction_used(self, archive_size: int) -> float:
        if archive_size <= 0:
            return 0.0
        return self._peak / archive_size


def file_size(path: str) -> int:
    """Return the on-disk size of ``path`` without opening its content."""

    return os.stat(path).st_size
