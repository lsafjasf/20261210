"""Backward-compatible names for quota configuration and task records."""

from .archiver import ArchiveTask
from .policy import (
    DEFAULT_CHUNK_SIZE,
    DEFAULT_MAX_DEPTH,
    DEFAULT_MEMORY_LIMIT,
    DEFAULT_OUTPUT_LIMIT,
    DEFAULT_TEMP_RATIO,
    QuotaConfig,
)

MIB = 1024 * 1024
DEFAULT_MEMORY_LIMIT_BYTES = DEFAULT_MEMORY_LIMIT
DEFAULT_MAX_OUTPUT_BYTES = DEFAULT_OUTPUT_LIMIT

__all__ = [
    "ArchiveTask",
    "DEFAULT_CHUNK_SIZE",
    "DEFAULT_MAX_DEPTH",
    "DEFAULT_MAX_OUTPUT_BYTES",
    "DEFAULT_MEMORY_LIMIT",
    "DEFAULT_MEMORY_LIMIT_BYTES",
    "DEFAULT_OUTPUT_LIMIT",
    "DEFAULT_TEMP_RATIO",
    "MIB",
    "QuotaConfig",
]
