"""Multi-level archive with task-level depth, output, temp, and memory quotas."""

from .archiver import (
    ArchiveTask,
    collect_source_files,
    extract_archive,
    run_archive_task,
    verify_archive,
)
from .container import (
    MAGIC,
    assert_safe_arcname,
    is_safe_arcname,
    read_archive,
)
from .errors import (
    ArchiveError,
    CorruptArchiveError,
    MemoryLimitError,
    QuotaExceededError,
    UnsafePathError,
)
from .policy import QuotaConfig

__version__ = "1.0.0"

__all__ = [
    "ArchiveError",
    "ArchiveScheduler",
    "ArchiveTask",
    "CorruptArchiveError",
    "MAGIC",
    "MemoryLimitError",
    "QuotaConfig",
    "QuotaExceededError",
    "UnsafePathError",
    "assert_safe_arcname",
    "collect_source_files",
    "extract_archive",
    "is_safe_arcname",
    "read_archive",
    "run_archive_task",
    "verify_archive",
]


def __getattr__(name):
    if name == "ArchiveScheduler":
        from .scheduler import ArchiveScheduler

        return ArchiveScheduler
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
