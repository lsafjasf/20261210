"""blockstream: recoverable, streaming, block-based compression.

Public API:

* :class:`BlockCompressor` / :func:`compress_file`
* :class:`BlockDecompressor` / :func:`decompress_file`
* :func:`decompress_many` / :func:`decompress_blocks_parallel`
* exceptions: :class:`CorruptBlockError`, :class:`Cancelled`,
  :class:`TruncatedStreamError`
"""

from .compressor import BlockCompressor, compress_file
from .decompressor import BlockDecompressor, DecompressStats, decompress_file
from .errors import (BlockStreamError, Cancelled, CorruptBlockError,
                     TruncatedStreamError)
from .parallel import decompress_blocks_parallel, decompress_many

__all__ = [
    "BlockCompressor",
    "BlockDecompressor",
    "BlockStreamError",
    "Cancelled",
    "CorruptBlockError",
    "DecompressStats",
    "TruncatedStreamError",
    "compress_file",
    "decompress_blocks_parallel",
    "decompress_file",
    "decompress_many",
]

__version__ = "1.0.0"
