"""Columnar table layout and the scan/query engine."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List, Sequence

from .column import BlockStats, ColumnBlock
from .enums import DType, IsolationMode, zero_value
from .errors import DictionaryReferenceError, FaultTracker


@dataclass
class EqualityPredicate:
    """Simple equality filter evaluated against dictionary-decoded values."""

    column_name: str
    expected: object


@dataclass
class QueryResult:
    rows: List[Dict[str, object]]
    stats: "QueryStats"


@dataclass
class QueryStats:
    mode: IsolationMode
    cells_requested: int = 0
    cells_read: int = 0
    cells_zeroed: int = 0
    metadata_reads: int = 0
    aborted: bool = False
    abort_reason: str | None = None
    tracker: FaultTracker = field(default_factory=FaultTracker)

    def healthy_read_rate(self, healthy_cell_count: int) -> float:
        """Read rate over cells belonging to healthy columns only.

        Faulty columns are excluded from the denominator by contract; they are
        expected to emit zeros, not values.
        """
        if healthy_cell_count == 0:
            return 1.0
        return min(1.0, self.cells_read / healthy_cell_count)


class ColumnarTable:
    """A table sharded into row groups, each holding per-column blocks."""

    def __init__(self, name: str, mode: IsolationMode):
        self.name = name
        self.mode = mode
        self._columns: Dict[str, int] = {}
        self._dtypes: Dict[int, DType] = {}
        self._blocks: Dict[int, Dict[int, ColumnBlock]] = {}

    def register_column(self, column_id: int, column_name: str, dtype: DType) -> None:
        self._columns[column_name] = column_id
        self._dtypes[column_id] = dtype

    def add_block(self, block: ColumnBlock) -> None:
        self._blocks.setdefault(block.row_group_id, {})[block.column_id] = block

    @property
    def num_row_groups(self) -> int:
        return len(self._blocks)

    def blocks_for(self, row_group_id: int) -> List[ColumnBlock]:
        return [
            self._blocks[row_group_id][column_id]
            for column_id in sorted(self._blocks[row_group_id])
        ]

    def query(
        self,
        projected_columns: Sequence[str],
        predicate: EqualityPredicate | None = None,
    ) -> QueryResult:
        stats = QueryStats(mode=self.mode)
        rows: List[Dict[str, object]] = []

        for row_group_id in sorted(self._blocks):
            group = self._blocks[row_group_id]
            materialized = self._materialize_group(group, projected_columns, stats)
            if materialized is None:
                return QueryResult(rows=rows, stats=stats)
            group_rows = self._filter_and_project(
                group, materialized, projected_columns, predicate
            )
            rows.extend(group_rows)

        return QueryResult(rows=rows, stats=stats)

    def _materialize_group(
        self,
        group: Dict[int, ColumnBlock],
        projected_columns: Sequence[str],
        stats: QueryStats,
    ) -> Dict[int, List] | None:
        materialized: Dict[int, List] = {}
        for column_name in projected_columns:
            column_id = self._columns[column_name]
            block = group[column_id]
            stats.cells_requested += block.num_rows
            try:
                values, block_stats = block.materialize(stats.tracker)
            except DictionaryReferenceError as exc:
                stats.aborted = True
                stats.abort_reason = str(exc)
                return None
            self._accumulate(stats, block_stats)
            materialized[column_id] = values
        return materialized

    @staticmethod
    def _accumulate(stats: QueryStats, block_stats: BlockStats) -> None:
        stats.cells_read += block_stats.cells_read
        stats.cells_zeroed += block_stats.cells_zeroed
        stats.metadata_reads += block_stats.metadata_reads

    def _filter_and_project(
        self,
        group: Dict[int, ColumnBlock],
        materialized: Dict[int, List],
        projected_columns: Sequence[str],
        predicate: EqualityPredicate | None,
    ) -> List[Dict[str, object]]:
        first = next(iter(materialized.values()))
        num_rows = len(first)
        out: List[Dict[str, object]] = []

        for row in range(num_rows):
            if predicate is not None and not self._matches(group, materialized, predicate, row):
                continue
            record: Dict[str, object] = {}
            for column_name in projected_columns:
                column_id = self._columns[column_name]
                record[column_name] = materialized[column_id][row]
            out.append(record)

        return out

    def _matches(
        self,
        group: Dict[int, ColumnBlock],
        materialized: Dict[int, List],
        predicate: EqualityPredicate,
        row: int,
    ) -> bool:
        column_id = self._columns[predicate.column_name]
        block = group.get(column_id)
        if block is None or not block.is_healthy:
            # Faulty filter columns cannot match; containment over false positives.
            return False
        return materialized[column_id][row] == predicate.expected

    def healthy_cell_count(self, projected_columns: Sequence[str]) -> int:
        """Cells owned by fully healthy blocks.

        Blocks with any fault (block-level footer or corrupt dictionary cells)
        are error columns and excluded: their cells are expected as zeros, so
        they must not dilute the healthy-column read rate.
        """
        total = 0
        for group in self._blocks.values():
            for column_name in projected_columns:
                block = group[self._columns[column_name]]
                if block.is_healthy:
                    total += block.num_rows
        return total

    def zero_column_sentinel(self, column_name: str):
        return zero_value(self._dtypes[self._columns[column_name]])
