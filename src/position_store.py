"""New consumer-position store with epoch fencing and monotonic CAS commits."""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field


class StoreError(Exception):
    """Base class for position-store errors."""


class FencedError(StoreError):
    """Writer carries a stale epoch and is fenced off."""


class RegressionError(StoreError):
    """Attempt to move the position backwards."""


class SkipError(StoreError):
    """Attempt to skip unconsumed messages."""


class ConflictError(StoreError):
    """CAS failure: expected position does not match the current one."""


class BeyondHighWatermarkError(StoreError):
    """Attempt to commit past the end of the log."""


@dataclass(frozen=True)
class Position:
    offset: int
    epoch: int
    source: str


@dataclass
class _Entry:
    offset: int
    epoch: int
    origin: str
    seen_commits: set[tuple[int, int]] = field(default_factory=set)


NEW_STORE = "new-store"


class PositionStore:
    """Stores the logical position per (group, partition).

    The logical position may only advance contiguously or stay put:
    a commit must either replay the current offset (idempotent hold) or
    advance it by exactly the number of consumed messages.
    """

    def __init__(self, latency_sampler=None, clock=time.monotonic):
        self._entries: dict[tuple[str, int], _Entry] = {}
        self._high_watermarks: dict[int, int] = {}
        self._lock = threading.Lock()
        self._latency_sampler = latency_sampler or (lambda: 0.0)
        self._clock = clock
        self.query_latencies_ms: list[float] = []

    def set_high_watermark(self, partition: int, high_watermark: int) -> None:
        with self._lock:
            self._high_watermarks[partition] = high_watermark

    def init_from_legacy(self, group: str, partition: int, offset: int, epoch: int) -> Position:
        """Initialise a position taken over from the legacy group."""
        key = (group, partition)
        with self._lock:
            existing = self._entries.get(key)
            if existing is not None and existing.epoch >= epoch:
                raise FencedError(f"epoch {epoch} not newer than {existing.epoch}")
            self._entries[key] = _Entry(offset=offset, epoch=epoch, origin="legacy")
            return Position(offset=offset, epoch=epoch, source=NEW_STORE)

    def fence(self, group: str, partition: int) -> int:
        """Bump the epoch so in-flight writers are fenced off."""
        key = (group, partition)
        with self._lock:
            entry = self._entries.get(key)
            if entry is None:
                raise ConflictError(f"no position for {key}")
            entry.epoch += 1
            return entry.epoch

    def commit(
        self,
        group: str,
        partition: int,
        epoch: int,
        expected: int,
        new_offset: int,
        consumed: int,
    ) -> Position:
        key = (group, partition)
        with self._lock:
            entry = self._entries.get(key)
            if entry is None:
                raise ConflictError(f"no position for {key}")
            if epoch != entry.epoch:
                raise FencedError(f"epoch {epoch} != current {entry.epoch}")

            idem_key = (epoch, new_offset)
            if new_offset == entry.offset or idem_key in entry.seen_commits:
                return Position(entry.offset, entry.epoch, NEW_STORE)

            if new_offset < entry.offset:
                raise RegressionError(f"{new_offset} < current {entry.offset}")
            if expected != entry.offset:
                raise ConflictError(f"expected {expected} != current {entry.offset}")
            if new_offset != expected + consumed:
                raise SkipError(f"{new_offset} != {expected} + {consumed}")
            high = self._high_watermarks.get(partition)
            if high is not None and new_offset > high:
                raise BeyondHighWatermarkError(f"{new_offset} > hw {high}")

            entry.offset = new_offset
            entry.seen_commits.add(idem_key)
            return Position(entry.offset, entry.epoch, NEW_STORE)

    def query(self, group: str, partition: int) -> Position | None:
        start = self._clock()
        try:
            delay = self._latency_sampler()
            if delay > 0:
                time.sleep(delay)
            with self._lock:
                entry = self._entries.get((group, partition))
                if entry is None:
                    return None
                return Position(entry.offset, entry.epoch, NEW_STORE)
        finally:
            self.query_latencies_ms.append((self._clock() - start) * 1000.0)
