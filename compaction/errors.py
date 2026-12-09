class CompactionError(Exception):
    """Base error for the compaction package."""


class CorruptStoreError(CompactionError):
    """Persistent data is malformed or internally inconsistent."""


class StaleSnapshotError(CompactionError):
    """The manifest changed in a way that cannot be committed safely."""


class MissingSegmentError(CorruptStoreError):
    """A manifest references an immutable segment that is not available."""


class MemoryBudgetError(CompactionError):
    """A single streaming unit cannot fit within the configured memory budget."""


class ConcurrentCompactionError(CompactionError):
    """Another process currently owns the compaction lock."""
