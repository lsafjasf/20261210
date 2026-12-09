"""Core enumerations and dtype helpers for the columnar engine."""

from __future__ import annotations

import enum


class IsolationMode(enum.Enum):
    """How dictionary references shared by multiple column blocks are resolved.

    DEFAULT:
        Blocks reach the shared dictionary through a direct reference. A corrupt
        index (out of dictionary bounds) raises and aborts the whole scan, so a
        single bad column can prevent healthy columns from being read.

    DICT_REF_ISOLATION:
        Every column block owns a lightweight guarded reference bound to its
        column boundary (column id + row group id + valid index range). Bad
        references are contained inside the owning block: the error column
        emits dtype zero values while every healthy column keeps reading at
        100%. Dictionary payload is never copied.
    """

    DEFAULT = "default"
    DICT_REF_ISOLATION = "dict_ref_isolation"


class DType(enum.Enum):
    INT32 = "int32"
    INT64 = "int64"
    FLOAT64 = "float64"
    STRING = "string"
    BOOL = "bool"


_ZERO_VALUES = {
    DType.INT32: 0,
    DType.INT64: 0,
    DType.FLOAT64: 0.0,
    DType.STRING: "",
    DType.BOOL: False,
}


def zero_value(dtype: DType):
    """Return the mandated zero output for a faulty column of ``dtype``."""
    return _ZERO_VALUES[dtype]
