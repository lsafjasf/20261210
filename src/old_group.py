"""Legacy consumer-group offset store with seal and hard TTL."""

from __future__ import annotations

import enum
import threading

from .position_store import FencedError, RegressionError

LEGACY_TTL_SECONDS = 15 * 60


class LegacyState(enum.Enum):
    ACTIVE = "active"
    SEALED = "sealed"
    EXPIRED = "expired"


class LegacyExpiredError(FencedError):
    """The legacy group has been destroyed."""


class LegacyGroup:
    """Emulates the old consumer-group offset store.

    Once sealed it rejects every commit; once the TTL elapses it is
    destroyed and even reads fail. Writes are accepted only while ACTIVE.
    """

    def __init__(self, group: str, clock, ttl_seconds: float = LEGACY_TTL_SECONDS):
        self.group = group
        self._clock = clock
        self._ttl = ttl_seconds
        self._state = LegacyState.ACTIVE
        self._sealed_at: float | None = None
        self._offsets: dict[int, int] = {}
        self._epoch = 1
        self._lock = threading.Lock()

    def _refresh(self) -> None:
        if (
            self._state is LegacyState.SEALED
            and self._sealed_at is not None
            and self._clock() - self._sealed_at >= self._ttl
        ):
            self._state = LegacyState.EXPIRED
            self._offsets.clear()

    @property
    def state(self) -> LegacyState:
        with self._lock:
            self._refresh()
            return self._state

    @property
    def epoch(self) -> int:
        with self._lock:
            return self._epoch

    def commit(self, partition: int, offset: int) -> None:
        with self._lock:
            self._refresh()
            if self._state is LegacyState.EXPIRED:
                raise LegacyExpiredError("legacy group destroyed")
            if self._state is LegacyState.SEALED:
                raise FencedError("legacy group sealed: writes fenced")
            current = self._offsets.get(partition, 0)
            if offset < current:
                raise RegressionError(f"{offset} < current {current}")
            self._offsets[partition] = offset

    def snapshot(self, partition: int) -> tuple[int, int]:
        """High-watermark read used by the takeover coordinator."""
        with self._lock:
            self._refresh()
            if self._state is LegacyState.EXPIRED:
                raise LegacyExpiredError("legacy group destroyed")
            return self._offsets.get(partition, 0), self._epoch

    def seal(self) -> None:
        with self._lock:
            if self._state is LegacyState.ACTIVE:
                self._state = LegacyState.SEALED
                self._sealed_at = self._clock()

    def reactivate(self, partition: int, offset: int) -> int:
        """Rollback path: restore a position and bump the epoch."""
        with self._lock:
            self._refresh()
            if self._state is LegacyState.EXPIRED:
                raise LegacyExpiredError("legacy group destroyed")
            self._state = LegacyState.ACTIVE
            self._sealed_at = None
            self._epoch += 1
            self._offsets[partition] = offset
            return self._epoch
