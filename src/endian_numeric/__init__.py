"""Endian-aware, memory-mapped numeric files."""

from .errors import (
    ByteOrderMismatch,
    InvalidFormatError,
    MetadataTooLargeError,
    NumericFileError,
    PayloadChecksumError,
)
from .format import BIG, DTYPES, LITTLE, NATIVE, ORIGINAL
from .reader import DEFAULT_CACHE_LIMIT, NumericReader
from .writer import write_numeric

__all__ = [
    "BIG",
    "DEFAULT_CACHE_LIMIT",
    "DTYPES",
    "LITTLE",
    "NATIVE",
    "NumericFileError",
    "ByteOrderMismatch",
    "InvalidFormatError",
    "MetadataTooLargeError",
    "NumericReader",
    "ORIGINAL",
    "PayloadChecksumError",
    "write_numeric",
]
__version__ = "0.1.0"
