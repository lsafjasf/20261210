"""Bounded retransmission handling that prevents retry storms.

Corruption-driven retransmits share the same queue and circuit breaker:

* exponential backoff with jitter and a hard attempt cap per batch;
* a bounded queue (``max_pending``) that rejects instead of growing memory;
* de-duplication of concurrent/repeated requests for the same batch/block;
* a circuit breaker that opens after too many consecutive failures so a
  poison batch cannot starve healthy traffic.
"""

from __future__ import annotations

import enum
import random
from dataclasses import dataclass, field


class RetryDecision(enum.Enum):
    RETRY = "retry"
    GIVE_UP = "give_up"


@dataclass(slots=True)
class RetryPolicy:
    """Backoff and circuit-breaker configuration."""

    max_attempts: int = 5
    base_delay: float = 0.05
    max_delay: float = 2.0
    multiplier: float = 2.0
    jitter: float = 0.1
    failure_threshold: int = 8
    recovery_delay: float = 5.0

    def backoff_delay(self, attempt: int, rng: random.Random | None = None) -> float:
        """Delay before ``attempt`` (1-based) with bounded jitter."""
        if attempt <= 1:
            return 0.0
        raw = self.base_delay * (self.multiplier ** (attempt - 2))
        capped = min(raw, self.max_delay)
        spread = capped * self.jitter
        source = rng or random
        return max(0.0, capped + source.uniform(-spread, spread))

    def decide(self, attempt: int) -> RetryDecision:
        return (
            RetryDecision.RETRY
            if attempt < self.max_attempts
            else RetryDecision.GIVE_UP
        )


class CircuitOpenError(RuntimeError):
    """Raised when the circuit breaker is open."""


@dataclass(slots=True)
class _Pending:
    batch_id: str
    block_indices: tuple[int, ...]
    attempts: int = 0
    enqueued_at: float = 0.0


@dataclass(slots=True)
class RetryQueue:
    """Bounded, de-duplicating retransmission queue with a circuit breaker."""

    policy: RetryPolicy = field(default_factory=RetryPolicy)
    max_pending: int = 1024
    clock: callable = None
    rng: random.Random | None = None
    _items: dict[str, _Pending] = field(default_factory=dict, init=False)
    _consecutive_failures: int = field(default=0, init=False)
    _opened_at: float | None = field(default=None, init=False)

    def __post_init__(self) -> None:
        import time

        if self.clock is None:
            self.clock = time.monotonic

    @property
    def pending(self) -> int:
        return len(self._items)

    @property
    def circuit_open(self) -> bool:
        if self._opened_at is None:
            return False
        if self.clock() - self._opened_at >= self.policy.recovery_delay:
            # Half-open: allow one trial through.
            self._opened_at = None
            self._consecutive_failures = 0
            return False
        return True

    def _ensure_circuit_closed(self) -> None:
        if self.circuit_open:
            raise CircuitOpenError(
                "retry circuit open; retransmissions temporarily blocked"
            )

    def request(self, batch_id: str, block_indices: list[int]) -> bool:
        """Enqueue (or merge) a repair request.

        Returns True when a new request was queued, False when it was merged
        into an existing pending request or rejected as a duplicate.
        """
        self._ensure_circuit_closed()
        existing = self._items.get(batch_id)
        if existing is not None:
            merged = tuple(sorted(set(existing.block_indices) | set(block_indices)))
            existing.block_indices = merged
            return False
        if len(self._items) >= self.max_pending:
            raise CircuitOpenError("retry queue is full")
        self._items[batch_id] = _Pending(
            batch_id=batch_id,
            block_indices=tuple(sorted(block_indices)),
            enqueued_at=self.clock(),
        )
        return True

    def next_delay(self, batch_id: str) -> tuple[RetryDecision, float]:
        """Advance one attempt and return the decision and backoff delay."""
        pending = self._items[batch_id]
        pending.attempts += 1
        decision = self.policy.decide(pending.attempts)
        if decision is RetryDecision.GIVE_UP:
            self._items.pop(batch_id, None)
            return decision, 0.0
        return decision, self.policy.backoff_delay(pending.attempts, self.rng)

    def record_success(self, batch_id: str) -> None:
        self._items.pop(batch_id, None)
        self._consecutive_failures = 0

    def record_failure(self, batch_id: str) -> None:
        self._consecutive_failures += 1
        if self._consecutive_failures >= self.policy.failure_threshold:
            self._opened_at = self.clock()

    def drain(self) -> list[tuple[str, tuple[int, ...]]]:
        """Snapshot pending work, e.g. for persistence across a restart."""
        return [
            (item.batch_id, item.block_indices)
            for item in self._items.values()
        ]
