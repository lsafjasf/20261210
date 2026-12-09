"""Column blocks: dictionary-encoded storage with per-block fault isolation."""

from __future__ import annotations

from array import array
from dataclasses import dataclass
from typing import List, Sequence

from .dict_ref import DictRef
from .enums import DType, zero_value
from .errors import ColumnFaultError, DictionaryReferenceError, FaultTracker


@dataclass
class BlockStats:
    """Counters produced while materializing one column block."""

    cells_read: int = 0
    cells_zeroed: int = 0
    metadata_reads: int = 0
    aborted: bool = False


class ColumnBlock:
    """One (column, row-group) block of dictionary-indexed cells.

    The block only stores compact integer indices plus a lightweight
    :class:`DictRef`. A block-level fault (e.g. torn footer) is marked with
    :meth:`mark_faulty`; cell-level corrupt indices are encoded as negative
    values and caught by the guarded reference.
    """

    __slots__ = ("column_id", "column_name", "row_group_id", "dtype", "num_rows", "_indices", "dict_ref", "faulty", "fault_reason", "corrupt_cells")

    def __init__(
        self,
        column_id: int,
        column_name: str,
        row_group_id: int,
        dtype: DType,
        indices: Sequence[int],
        dict_ref: DictRef,
    ):
        self.column_id = column_id
        self.column_name = column_name
        self.row_group_id = row_group_id
        self.dtype = dtype
        self.num_rows = len(indices)
        self._indices = array("i", indices)
        self.dict_ref = dict_ref
        self.faulty = False
        self.fault_reason: str | None = None
        self.corrupt_cells: set[int] = set()

    @property
    def is_healthy(self) -> bool:
        """A block is healthy only when it has no block-level or cell fault."""
        return not self.faulty and not self.corrupt_cells

    def mark_faulty(self, reason: str = "block marked faulty") -> None:
        """Simulate a torn/corrupt block footer or checksum failure."""
        self.faulty = True
        self.fault_reason = reason

    def corrupt_cell(self, row: int, sentinel: int = -1) -> None:
        """Overwrite one cell with an index that violates the column boundary."""
        self._indices[row] = sentinel
        self.corrupt_cells.add(row)

    def descriptor_bytes(self) -> int:
        # Block header (fixed) plus the dictionary reference descriptor.
        return 36 + self.dict_ref.descriptor_bytes()

    def materialize(
        self,
        tracker: FaultTracker | None,
    ) -> tuple[List, BlockStats]:
        """Decode the block into a materialized column of ``num_rows`` cells.

        Isolation mode never raises: any fault is contained to this block and
        the affected cells come back as the dtype zero value. Default mode lets
        :class:`DictionaryReferenceError` propagate so the scan aborts, showing
        why shared-dictionary isolation is required.
        """
        stats = BlockStats()
        stats.metadata_reads += 1  # block header
        zero = zero_value(self.dtype)

        if self.faulty:
            stats.metadata_reads += 1  # ref descriptor consulted in isolation
            stats.cells_zeroed = self.num_rows
            if tracker is not None:
                tracker.record(
                    self.column_id,
                    self.row_group_id,
                    self.fault_reason or "block fault",
                    self.num_rows,
                )
            return [zero] * self.num_rows, stats

        if self.dict_ref.isolated:
            return self._materialize_isolated(tracker, stats, zero)
        return self._materialize_direct(stats)

    def _materialize_isolated(
        self,
        tracker: FaultTracker | None,
        stats: BlockStats,
        zero,
    ) -> tuple[List, BlockStats]:
        stats.metadata_reads += 1  # guarded boundary descriptor
        out: List = [None] * self.num_rows
        for row, index in enumerate(self._indices):
            try:
                out[row] = self.dict_ref.resolve(index)
                stats.cells_read += 1
            except ColumnFaultError as exc:
                out[row] = zero
                stats.cells_zeroed += 1
                if tracker is not None:
                    tracker.record(
                        self.column_id,
                        self.row_group_id,
                        str(exc),
                        1,
                    )
        return out, stats

    def _materialize_direct(self, stats: BlockStats) -> tuple[List, BlockStats]:
        out: List = [None] * self.num_rows
        for index in self._indices:
            # Propagates DictionaryReferenceError: the whole scan aborts.
            out[stats.cells_read] = self.dict_ref.resolve(index)
            stats.cells_read += 1
        return out, stats
