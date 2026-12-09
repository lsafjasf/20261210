"""String-table random-access readers.

Two implementations share the same on-disk/in-memory layout:

* :class:`BaselineStringTable` -- the classic unchecked direct reader.  It is
  the throughput baseline (no relationship validation, no range guard).
* :class:`PrecheckedStringTable` -- the offset-relationship precheck mode.
  The offset chain is validated once up front; defective entries are
  quarantined with exact :class:`OffsetDefect` locations and every payload
  slice passes through a :class:`CheckedBuffer`.  Healthy-table reads keep
  the same arithmetic as the baseline so the throughput overhead stays far
  below the 15% budget.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from .buffer import CheckedBuffer
from .errors import (
    OffsetDefect,
    PrecheckFailed,
    PrecheckReport,
    StringTableDefectError,
)
from .validate import precheck_offsets


class _BaseReader:
    __slots__ = ("_data", "_offsets", "_count", "_data_size")

    def __init__(self, data: bytes | bytearray | memoryview, offsets: Sequence[int]) -> None:
        self._data = data
        self._offsets = offsets
        self._count = len(offsets)
        self._data_size = len(data)

    def __len__(self) -> int:
        return self._count

    @property
    def count(self) -> int:
        return self._count

    @property
    def data_size(self) -> int:
        return self._data_size

    def span(self, index: int) -> tuple[int, int]:
        """Derived ``[start, end)`` range of ``index``."""

        if index < 0 or index >= self._count:
            raise IndexError(f"string index {index} out of range [0, {self._count})")
        start = int(self._offsets[index])
        end = int(self._offsets[index + 1]) if index + 1 < self._count else self._data_size
        return start, end

    def get_str(self, index: int, encoding: str = "utf-8") -> str:
        return self.get_bytes(index).decode(encoding)  # type: ignore[attr-defined]


class BaselineStringTable(_BaseReader):
    """Unchecked random-access reader used as the throughput reference."""

    def get_bytes(self, index: int) -> bytes | bytearray | memoryview:
        if index < 0 or index >= self._count:
            raise IndexError(f"string index {index} out of range [0, {self._count})")
        start = int(self._offsets[index])
        end = int(self._offsets[index + 1]) if index + 1 < self._count else self._data_size
        # Deliberately direct: no precheck, no bounds guard.  Python slicing
        # clamps out-of-range ends, which is exactly the hazard the precheck
        # mode eliminates before random access.
        return self._data[start:end]


class PrecheckedStringTable(_BaseReader):
    """Reader in offset-relationship precheck mode."""

    __slots__ = ("report", "buffer", "_blocked", "_reason", "_verified")

    def __init__(
        self,
        data: bytes | bytearray | memoryview,
        offsets: Sequence[int],
        report: PrecheckReport | None = None,
        *,
        buffer: CheckedBuffer | None = None,
        strict: bool = False,
    ) -> None:
        super().__init__(data, offsets)
        self.report = report if report is not None else precheck_offsets(self._data_size, offsets)
        self.buffer = buffer if buffer is not None else CheckedBuffer(data)
        self._blocked = self.report.blocked_indices()
        self._reason: dict[int, OffsetDefect] = {}
        for defect in self.report.defects:
            for affected in defect.affected:
                self._reason.setdefault(affected, defect)
        # A clean precheck proves the whole offset chain in-bounds and
        # ordered; the random-read hot path can then match the baseline.
        # Tables with defects stay on the quarantine + CheckedBuffer path.
        self._verified = self.report.ok
        if strict and not self.report.ok:
            raise PrecheckFailed(self.report)

    @classmethod
    def open(
        cls,
        data: bytes | bytearray | memoryview,
        offsets: Sequence[int],
        *,
        strict: bool = False,
    ) -> "PrecheckedStringTable":
        """Run the precheck and construct the guarded reader."""

        report = precheck_offsets(len(data), offsets)
        return cls(data, offsets, report=report, strict=strict)

    @property
    def precheck_ok(self) -> bool:
        return self.report.ok

    @property
    def blocked_indices(self) -> frozenset[int]:
        return self._blocked

    def is_readable(self, index: int) -> bool:
        return 0 <= index < self._count and index not in self._blocked

    def defect_at(self, index: int) -> OffsetDefect | None:
        return self._reason.get(index)

    def get_bytes(self, index: int) -> bytes | bytearray | memoryview:
        if index < 0 or index >= self._count:
            raise IndexError(f"string index {index} out of range [0, {self._count})")
        if not self._verified:
            defect = self._reason.get(index)
            if defect is not None:
                # Quarantine before touching the payload: the bad range is
                # never submitted to the buffer layer, so no OOB access occurs.
                raise StringTableDefectError(defect)
        start = int(self._offsets[index])
        end = int(self._offsets[index + 1]) if index + 1 < self._count else self._data_size
        if self._verified:
            # Precheck established 0 <= start <= end <= data_size for every
            # entry; direct slicing is safe and keeps throughput at baseline.
            return self._data[start:end]
        # Defence-in-depth for partially valid (corrupt-report) tables.
        return self.buffer.slice(start, end)

    def read_safe(self, index: int, default: Any = None) -> bytes | bytearray | memoryview | Any:
        """Return the string bytes or ``default`` for quarantined entries."""

        try:
            return self.get_bytes(index)
        except StringTableDefectError:
            return default

    def read_str_safe(self, index: int, default: str | None = None, encoding: str = "utf-8") -> str | None:
        value = self.read_safe(index)
        if value is None:
            return default
        return bytes(value).decode(encoding)
