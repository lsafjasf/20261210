"""Exception hierarchy and fault bookkeeping."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import List


class ColumnarError(Exception):
    """Base class for every engine error."""


class DictionaryReferenceError(ColumnarError):
    """Raised in DEFAULT mode when a dictionary index leaves the dict bounds."""


class ColumnFaultError(ColumnarError):
    """Raised internally when a faulty column block is touched."""


@dataclass
class Fault:
    """A single contained fault recorded during an isolated read."""

    column_id: int
    row_group_id: int
    reason: str
    rows_affected: int


@dataclass
class FaultTracker:
    """Collects faults without ever raising across column boundaries."""

    faults: List[Fault] = field(default_factory=list)

    def record(self, column_id: int, row_group_id: int, reason: str, rows_affected: int) -> None:
        self.faults.append(
            Fault(
                column_id=column_id,
                row_group_id=row_group_id,
                reason=reason,
                rows_affected=rows_affected,
            )
        )

    @property
    def faulty_columns(self) -> frozenset[int]:
        return frozenset(fault.column_id for fault in self.faults)
