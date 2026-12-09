"""Exception hierarchy for blockstream."""


class BlockStreamError(Exception):
    """Base class for all blockstream errors."""


class CorruptBlockError(BlockStreamError):
    """A block failed validation (bad header, bad payload CRC, ...).

    Carries the stream offset where the corruption was detected and the
    block index that was expected, so callers can report precise gaps.
    """

    def __init__(self, message, offset=None, expected_index=None):
        super().__init__(message)
        self.offset = offset
        self.expected_index = expected_index


class Cancelled(BlockStreamError):
    """Raised when a decompression is cancelled mid-stream."""


class TruncatedStreamError(BlockStreamError):
    """The stream ended in the middle of a block."""
