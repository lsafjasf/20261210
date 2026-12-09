"""archnav: append-only archive reader with local-navigation recovery.

The archive is a sequence of self-describing, checksummed entry frames
followed by an optional tail index.  When the tail index is missing or
incomplete (truncated archive, torn write, lost footer) the reader falls
back to *directory local-navigation mode*: it rescans the archive frame by
frame using each frame's embedded magic/header/checksum, verifies every
reachable entry and still produces a verifiable view of all healthy entries.
"""

from .format import (
    HEADER_SIZE,
    TAIL_FOOTER_SIZE,
    ArchiveFormatError,
    EntryFrame,
    TailIndex,
    crc32_bytes,
    encode_entry_header,
    parse_entry_header,
    parse_tail_footer,
)
from .budget import TempBudget, TempBudgetExceeded
from .writer import ArchiveWriter
from .reader import (
    ArchiveReader,
    EntryView,
    ErrorRecord,
    RecoveryReport,
    open_archive,
)

__all__ = [
    "HEADER_SIZE",
    "TAIL_FOOTER_SIZE",
    "ArchiveFormatError",
    "EntryFrame",
    "TailIndex",
    "crc32_bytes",
    "encode_entry_header",
    "parse_entry_header",
    "parse_tail_footer",
    "TempBudget",
    "TempBudgetExceeded",
    "ArchiveWriter",
    "ArchiveReader",
    "EntryView",
    "ErrorRecord",
    "RecoveryReport",
    "open_archive",
]

__version__ = "1.0.0"
