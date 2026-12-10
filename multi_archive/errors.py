"""Exception hierarchy for the multi-level archive system."""


class ArchiveError(Exception):
    """Base class for all archive related errors."""


class QuotaExceededError(ArchiveError):
    """Raised when a task level resource quota is exceeded."""

    def __init__(self, metric, limit, observed, reason=None):
        self.metric = metric
        self.limit = limit
        self.observed = observed
        if reason is None:
            reason = f"{metric} {observed} exceeds limit {limit}"
        super().__init__(reason)
        self.reason = reason

    def to_dict(self):
        return {
            "type": type(self).__name__,
            "metric": self.metric,
            "reason": self.reason,
            "limit": self.limit,
            "observed": self.observed,
        }


class MemoryLimitError(QuotaExceededError):
    """Raised when a task exceeds its resident memory limit."""

    def __init__(self, limit, observed, reason=None):
        if reason is None:
            reason = f"task memory usage {observed} bytes exceeds limit {limit} bytes"
        super().__init__("memory_bytes", limit, observed, reason)


class CorruptArchiveError(ArchiveError):
    """Raised when an archive fails structural or checksum verification."""


class UnsafePathError(ArchiveError):
    """Raised when an archive entry uses an unsafe path."""


# Compatibility aliases for callers using the original exception names.
MultiArchiveError = ArchiveError
ArchiveFormatError = CorruptArchiveError
TaskCancelledError = QuotaExceededError
