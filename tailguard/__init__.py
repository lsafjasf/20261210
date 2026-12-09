"""tailguard: file tail-integrity detection with zero silent partial reads."""

from .errors import (
    CorruptFileError,
    FileReplacedError,
    NoReadableVersionError,
    TailGuardError,
    TruncatedFileError,
)
from .reader import list_versions, load_verified, read_file, read_version
from .writer import write_file, write_multi

__all__ = [
    "TailGuardError",
    "TruncatedFileError",
    "CorruptFileError",
    "FileReplacedError",
    "NoReadableVersionError",
    "load_verified",
    "read_file",
    "read_version",
    "list_versions",
    "write_file",
    "write_multi",
]
