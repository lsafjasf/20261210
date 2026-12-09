"""Integrity-gated binary block consumption."""

from .errors import (
    BlockGateError,
    BlockSizeError,
    ErrorLocation,
    FileHeaderError,
    FooterError,
    FrameError,
    IntegrityError,
    SequenceError,
    TrailingDataError,
    TruncatedError,
)
from .format import (
    MAX_BLOCK_SIZE,
    BinaryBlockWriter,
    write_blocks,
)
from .reader import (
    BinaryBlockReader,
    ReadReport,
    VerifiedBlock,
    iter_verified_blocks,
    read_consume,
)
from .scanner import BinaryBlockScanner, ScanReport, scan_consume

__all__ = [
    "BinaryBlockReader",
    "BinaryBlockScanner",
    "BinaryBlockWriter",
    "BlockGateError",
    "BlockSizeError",
    "ErrorLocation",
    "FileHeaderError",
    "FooterError",
    "FrameError",
    "IntegrityError",
    "MAX_BLOCK_SIZE",
    "ReadReport",
    "ScanReport",
    "SequenceError",
    "TrailingDataError",
    "TruncatedError",
    "VerifiedBlock",
    "iter_verified_blocks",
    "read_consume",
    "scan_consume",
    "write_blocks",
]
