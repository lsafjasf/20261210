"""Exception and precise defect model for string-table offset precheck.

The precheck mode validates the *offset relationship* of a string table
before any random access.  Every structural violation is reported as an
:class:`OffsetDefect` with a stable location so that fault localization can
be asserted exactly (index + code + affected string indices).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Iterable


class DefectCode(str, Enum):
    """Structural defect families recognised by the offset precheck."""

    REVERSED_OFFSET = "reversed_offset"
    """内部倒序: ``offsets[i] < offsets[i - 1]`` (the chain moves backwards)."""

    OFFSET_OUT_OF_BOUNDS = "offset_out_of_bounds"
    """越界偏移: an offset itself lies outside the payload buffer."""

    RANGE_OUT_OF_BOUNDS = "range_out_of_bounds"
    """越界范围: a derived ``[start, end)`` string range crosses the buffer end."""


class StringTableError(RuntimeError):
    """Base class for string-table reading errors."""


class StringTableFormatError(StringTableError, ValueError):
    """The on-disk container is truncated or has an unknown header."""


class PrecheckFailed(StringTableError):
    """Raised by strict precheck mode when the offset report contains defects."""

    def __init__(self, report: "PrecheckReport") -> None:
        self.report = report
        super().__init__(report.summary())


class BufferBoundsError(IndexError, StringTableError):
    """A guarded byte range request fell outside the backing buffer."""


class StringTableDefectError(StringTableError):
    """Random access to an entry that the precheck marked as compromised."""

    def __init__(self, defect: "OffsetDefect") -> None:
        self.defect = defect
        super().__init__(f"string[{defect.index}] unsafe: {defect.message}")


@dataclass(frozen=True)
class OffsetDefect:
    """One exactly located offset-relationship defect.

    ``index`` is the offset-table position at which the violation is detected
    (for ``REVERSED_OFFSET`` this is the backward-moving entry ``i`` of the
    edge ``(i - 1, i)``; for the out-of-bounds families it is the string
    index whose offset/range is invalid).  ``affected`` lists the string
    indices whose byte ranges are compromised and must not be served.
    """

    code: DefectCode
    index: int
    message: str
    offset: int | None = None
    end: int | None = None
    buffer_size: int | None = None
    prev_index: int | None = None
    prev_offset: int | None = None
    edge: tuple[int, int] | None = None
    affected: tuple[int, ...] = field(default_factory=tuple)

    @property
    def code_value(self) -> str:
        return self.code.value if isinstance(self.code, DefectCode) else str(self.code)

    def location_key(self) -> tuple[str, int]:
        """Stable ``(code, index)`` key used by localization accuracy checks."""

        return (self.code_value, self.index)

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code_value,
            "index": self.index,
            "message": self.message,
            "offset": self.offset,
            "end": self.end,
            "buffer_size": self.buffer_size,
            "prev_index": self.prev_index,
            "prev_offset": self.prev_offset,
            "edge": list(self.edge) if self.edge is not None else None,
            "affected": list(self.affected),
        }


@dataclass
class PrecheckReport:
    """Result of a full offset-relationship precheck scan."""

    count: int
    data_size: int
    defects: list[OffsetDefect] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        """True when every offset relationship and range is valid."""

        return not self.defects

    @property
    def defect_count(self) -> int:
        return len(self.defects)

    def codes(self) -> list[str]:
        return [defect.code_value for defect in self.defects]

    def by_code(self, code: DefectCode | str) -> list[OffsetDefect]:
        wanted = code.value if isinstance(code, DefectCode) else str(code)
        return [d for d in self.defects if d.code_value == wanted]

    def location_keys(self) -> set[tuple[str, int]]:
        return {defect.location_key() for defect in self.defects}

    def blocked_indices(self) -> frozenset[int]:
        """String indices that must never be served from this table."""

        blocked: set[int] = set()
        for defect in self.defects:
            blocked.update(defect.affected)
        return frozenset(blocked)

    def reason_for(self, index: int) -> OffsetDefect | None:
        """Return the first defect that compromises ``index``, if any."""

        for defect in self.defects:
            if index in defect.affected:
                return defect
        return None

    def summary(self) -> str:
        if self.ok:
            return (
                f"offset precheck OK: {self.count} strings, "
                f"payload {self.data_size} bytes, 0 defects"
            )
        counts: dict[str, int] = {}
        for defect in self.defects:
            counts[defect.code_value] = counts.get(defect.code_value, 0) + 1
        detail = ", ".join(f"{code} x {n}" for code, n in sorted(counts.items()))
        lines = [
            f"offset precheck FAILED: {self.count} strings, "
            f"payload {self.data_size} bytes, {len(self.defects)} defect(s) "
            f"({detail})"
        ]
        lines.extend(f"  - [{d.code_value}] index={d.index}: {d.message}" for d in self.defects)
        return "\n".join(lines)

    def raise_if_failed(self) -> None:
        if not self.ok:
            raise PrecheckFailed(self)


def describe_locations(defects: Iterable[OffsetDefect]) -> list[dict[str, Any]]:
    return [defect.to_dict() for defect in defects]
