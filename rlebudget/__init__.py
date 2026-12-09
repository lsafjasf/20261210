"""Budgeted run-length compression sample library.

Public entry points::

    from rlebudget import StreamBudget, encode_rle, decode_rle

    wire = encode_rle(b"aaaaabbbbb")
    original = decode_rle(wire, StreamBudget(max_expansion_ratio=128,
                                             max_terminator_length=1))

The package uses only the Python standard library and streams decoded runs
through sinks so peak memory stays independent of output length.
"""

from .budget import StreamBudget, normalize_ratio
from .core import (
    DEFAULT_EXPANSION_RATIO,
    END_MARKER,
    MAX_RECORD_COUNT,
    DecodeStats,
    analyze_wire,
    count_decode,
    decode_rle,
    decode_rle_to_sink,
    encode_rle,
    stream_ratio,
)
from .errors import (
    BudgetExceededError,
    BudgetViolation,
    MalformedRleError,
    RleBudgetError,
    TruncatedRleError,
)
from .sinks import BytesSink, ChecksumSink, CountingSink, FileSink, RunSink
from .streaming import RleStreamDecoder, decode_chunks, decode_file

__version__ = "1.0.0"

__all__ = [
    "StreamBudget",
    "normalize_ratio",
    "encode_rle",
    "decode_rle",
    "decode_rle_to_sink",
    "count_decode",
    "analyze_wire",
    "stream_ratio",
    "DecodeStats",
    "BytesSink",
    "ChecksumSink",
    "CountingSink",
    "FileSink",
    "RunSink",
    "RleStreamDecoder",
    "decode_chunks",
    "decode_file",
    "RleBudgetError",
    "MalformedRleError",
    "TruncatedRleError",
    "BudgetExceededError",
    "BudgetViolation",
    "END_MARKER",
    "MAX_RECORD_COUNT",
    "DEFAULT_EXPANSION_RATIO",
    "__version__",
]
