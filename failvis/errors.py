"""Exception hierarchy for the failure-visibility store."""


class FailVisError(Exception):
    """Base class for every error raised by the package."""


class FlushError(FailVisError):
    """Raised by the journal when the underlying flush/fsync fails.

    The error always carries the write id that triggered the failed flush and
    the id of the fault event describing the failure, so attribution can never
    be lost between the storage layer and the client.
    """

    def __init__(self, write_id, event_id, reason, *, cause=None):
        self.write_id = write_id
        self.event_id = event_id
        self.reason = reason
        self.cause = cause
        super().__init__(f"flush failed for write {write_id!r}: {reason}")


class CommitFailed(FailVisError):
    """Client-visible failure of a committed write.

    Raised *instead of* a success acknowledgement when durability could not be
    guaranteed. The store never returns success for this write.
    """

    def __init__(self, write_id, event_id, reason, *, cause=None):
        self.write_id = write_id
        self.event_id = event_id
        self.reason = reason
        self.cause = cause
        super().__init__(
            f"commit failed for write {write_id!r} "
            f"(fault event {event_id}): {reason}"
        )


class WriteRejected(FailVisError):
    """Raised when a write is refused while the store is degraded.

    A degraded store rejects writes rather than accepting them against an
    unrepaired journal, preventing ambiguous acknowledgements.
    """

    def __init__(self, write_id, reason, *, event_id=None):
        self.write_id = write_id
        self.event_id = event_id
        self.reason = reason
        label = f" (fault event {event_id})" if event_id else ""
        super().__init__(f"write {write_id!r} rejected{label}: {reason}")


class StoreClosedError(FailVisError):
    """Raised when an operation is attempted on a closed store."""
