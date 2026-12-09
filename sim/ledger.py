"""Commit ledger tracking in-flight writes for replay and zero-loss assertion."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum


class LedgerState(str, Enum):
    IN_FLIGHT = "IN_FLIGHT"
    REPLAYING = "REPLAYING"
    COMMITTED = "COMMITTED"
    ABORTED = "ABORTED"


@dataclass
class LedgerEntry:
    key: int
    enqueue_at: float
    state: LedgerState = LedgerState.IN_FLIGHT
    replayed: bool = False
    commits: int = 0


class CommitLedger:
    """Proxy-side ledger; mirrors the four-state machine described in section 3.2."""

    def __init__(self) -> None:
        self._entries: dict[int, LedgerEntry] = {}

    def open(self, key: int, now: float) -> LedgerEntry:
        if key in self._entries:
            raise KeyError(f"duplicate idempotency key {key}")
        entry = LedgerEntry(key=key, enqueue_at=now)
        self._entries[key] = entry
        return entry

    def get(self, key: int) -> LedgerEntry:
        return self._entries[key]

    def mark_replaying(self, key: int) -> None:
        self._entries[key].state = LedgerState.REPLAYING

    def mark_committed(self, key: int) -> None:
        entry = self._entries[key]
        entry.state = LedgerState.COMMITTED
        entry.commits += 1

    def mark_aborted(self, key: int) -> None:
        self._entries[key].state = LedgerState.ABORTED

    def in_flight_keys(self) -> list[int]:
        return [
            key
            for key, entry in self._entries.items()
            if entry.state in (LedgerState.IN_FLIGHT, LedgerState.REPLAYING)
        ]

    def committed_keys(self) -> set[int]:
        return {
            key
            for key, entry in self._entries.items()
            if entry.state == LedgerState.COMMITTED
        }

    def double_commit_keys(self) -> set[int]:
        return {key for key, entry in self._entries.items() if entry.commits > 1}

    def snapshot(self) -> dict[int, LedgerEntry]:
        return dict(self._entries)


@dataclass
class BoundedQueue:
    """Per-class bounded queue with deadline eviction (design section 6.2)."""

    max_wait: float
    clock_now: callable
    items: list[int] = field(default_factory=list)
    timeouts: int = 0
    max_observed_wait: float = 0.0
    max_served_wait: float = 0.0
    _enqueued: dict[int, float] = field(default_factory=dict)

    def put(self, key: int) -> None:
        self._enqueued[key] = self.clock_now()
        self.items.append(key)

    def head_wait(self) -> float | None:
        if not self.items:
            return None
        return self.clock_now() - self._enqueued[self.items[0]]

    def drop_head_timeout(self) -> int:
        if not self.items:
            raise IndexError("empty queue")
        key = self.items.pop(0)
        self._enqueued.pop(key)
        self.timeouts += 1
        return key

    def pop_front(self) -> int | None:
        if not self.items:
            return None
        key = self.items.pop(0)
        wait = self.clock_now() - self._enqueued.pop(key)
        self.max_observed_wait = max(self.max_observed_wait, wait)
        if wait < self.max_wait:
            self.max_served_wait = max(self.max_served_wait, wait)
        return key

    def expire(self) -> list[int]:
        now = self.clock_now()
        expired = [
            key for key in self.items if now - self._enqueued[key] >= self.max_wait
        ]
        for key in expired:
            self.items.remove(key)
            self._enqueued.pop(key)
            self.timeouts += 1
        return expired

    def __len__(self) -> int:
        return len(self.items)
