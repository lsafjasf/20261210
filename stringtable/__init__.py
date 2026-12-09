"""String table reader with an offset-relationship precheck mode.

Public entry points::

    from stringtable import (
        BaselineStringTable,
        PrecheckedStringTable,
        precheck_offsets,
        StringTableBuilder,
        build_string_table,
        encode_table,
        decode_table,
        read_table_file,
        DefectCode,
        OffsetDefect,
        PrecheckReport,
        CheckedBuffer,
    )

The precheck mode validates the offset chain (internal reverse order and
out-of-bounds ranges) once before random access, localizes every defect to
its exact entry, and then serves only proven-safe ranges through a
bounds-checked buffer.
"""

from __future__ import annotations

from .buffer import CheckedBuffer
from .errors import (
    BufferBoundsError,
    DefectCode,
    OffsetDefect,
    PrecheckFailed,
    PrecheckReport,
    StringTableDefectError,
    StringTableError,
    StringTableFormatError,
)
from .format import (
    HEADER_SIZE,
    MAGIC,
    StringTableBuilder,
    LoadedTable,
    build_string_table,
    decode_table,
    encode_table,
    read_table_file,
)
from .reader import BaselineStringTable, PrecheckedStringTable
from .validate import precheck_offsets, spans_for_offsets

__version__ = "1.0.0"

__all__ = [
    "BaselineStringTable",
    "BufferBoundsError",
    "CheckedBuffer",
    "DefectCode",
    "HEADER_SIZE",
    "LoadedTable",
    "MAGIC",
    "OffsetDefect",
    "PrecheckFailed",
    "PrecheckReport",
    "PrecheckedStringTable",
    "StringTableBuilder",
    "StringTableDefectError",
    "StringTableError",
    "StringTableFormatError",
    "build_string_table",
    "decode_table",
    "encode_table",
    "precheck_offsets",
    "read_table_file",
    "spans_for_offsets",
    "__version__",
]
