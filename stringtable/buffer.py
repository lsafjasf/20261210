"""Instrumented bounds-checked payload buffer.

Every payload byte range read by a precheck-mode reader goes through
:meth:`CheckedBuffer.slice`.  The check is the defence-in-depth layer behind
the one-time offset precheck: even if a later code path mis-classified a
range, no out-of-bounds slice is ever returned.  The two counters make the
"zero out-of-bounds access" SLO directly measurable.
"""

from __future__ import annotations

from typing import Union

from .errors import BufferBoundsError

BufferLike = Union[bytes, bytearray, memoryview]


class CheckedBuffer:
    """A byte buffer whose range reads are validated and counted."""

    __slots__ = ("_data", "size", "range_checks", "successful_slices", "oob_attempts")

    def __init__(self, data: BufferLike) -> None:
        self._data = data
        self.size = len(data)
        #: Number of range requests submitted to ``slice``.
        self.range_checks = 0
        #: Number of requests that returned a slice.
        self.successful_slices = 0
        #: Number of requests that violated ``0 <= start <= end <= size``.
        self.oob_attempts = 0

    @property
    def data(self) -> BufferLike:
        return self._data

    def slice(self, start: int, end: int) -> BufferLike:
        """Return ``data[start:end]`` after validating the full range.

        Raises :class:`BufferBoundsError` (and counts an OOB attempt) instead
        of relying on Python's clamping slice semantics.
        """

        self.range_checks += 1
        if start < 0 or end < start or end > self.size:
            self.oob_attempts += 1
            raise BufferBoundsError(
                f"byte range [{start}, {end}) outside buffer of size {self.size}"
            )
        self.successful_slices += 1
        return self._data[start:end]

    def reset_counters(self) -> None:
        self.range_checks = 0
        self.successful_slices = 0
        self.oob_attempts = 0

    def __repr__(self) -> str:
        return (
            f"CheckedBuffer(size={self.size}, checks={self.range_checks}, "
            f"oob_attempts={self.oob_attempts})"
        )
