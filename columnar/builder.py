"""Helpers for building tables whose column blocks share dictionaries."""

from __future__ import annotations

from typing import Dict, Sequence, Tuple

from .column import ColumnBlock
from .dict_ref import DictRef, SharedDictionaryRegistry
from .dictionary import Dictionary
from .enums import DType, IsolationMode
from .table import ColumnarTable


def build_table(
    name: str,
    mode: IsolationMode,
    columns: Sequence[Tuple[int, str, DType, str]],
    shared_dictionaries: Dict[str, Tuple[DType, Sequence]],
    encoded_row_groups: Sequence[Dict[int, Sequence[int]]],
    registry: SharedDictionaryRegistry | None = None,
) -> Tuple[ColumnarTable, SharedDictionaryRegistry]:
    """Assemble a table from dictionary-indexed row groups.

    ``encoded_row_groups[g][column_id]`` holds the integer index vector for a
    block. Several columns intentionally point at the same dictionary id to
    exercise the shared-dictionary boundary rules.
    """
    registry = registry or SharedDictionaryRegistry()
    for dict_id, (dtype, values) in shared_dictionaries.items():
        registry.register(Dictionary(dict_id, dtype, values))

    table = ColumnarTable(name=name, mode=mode)
    column_dict: Dict[int, str] = {}
    for column_id, column_name, dtype, dict_id in columns:
        table.register_column(column_id, column_name, dtype)
        column_dict[column_id] = dict_id

    for row_group_id, group_vectors in enumerate(encoded_row_groups):
        for column_id, _column_name, _dtype, _dict_id in columns:
            indices = group_vectors[column_id]
            dict_id = column_dict[column_id]
            dict_ref = _make_ref(dict_id, registry, mode, column_id, row_group_id)
            table.add_block(
                ColumnBlock(
                    column_id=column_id,
                    column_name=_column_name,
                    row_group_id=row_group_id,
                    dtype=_dtype,
                    indices=indices,
                    dict_ref=dict_ref,
                )
            )
    return table, registry


def _make_ref(
    dict_id: str,
    registry: SharedDictionaryRegistry,
    mode: IsolationMode,
    column_id: int,
    row_group_id: int,
) -> DictRef:
    if mode is IsolationMode.DICT_REF_ISOLATION:
        return DictRef.guarded(dict_id, registry, column_id, row_group_id)
    return DictRef(dict_id, registry, isolated=False)
