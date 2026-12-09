"""Request-pinned, idempotent execution against database and message targets."""

from __future__ import annotations

import random
import threading
from collections import OrderedDict
from dataclasses import dataclass, field
from typing import Protocol

from .model import RouteDecision
from .router import RequestPinner, Router


class BackendError(Exception):
    """A retryable backend failure."""


class CrossVersionWriteError(BackendError):
    """The same operation was previously applied to a different lane."""


class Database(Protocol):
    def read(self, target: str, key: str) -> str: ...

    def write_once(self, target: str, operation_id: str, payload: str) -> None: ...


class MessageBus(Protocol):
    def publish_once(self, topic: str, operation_id: str, payload: str) -> None: ...


@dataclass
class ExecutionMetrics:
    """Fixed-size counters; no request history is retained."""

    reads: int = 0
    read_errors: int = 0
    writes: int = 0
    write_errors: int = 0
    retry_attempts: int = 0
    _lock: threading.Lock = field(
        default_factory=threading.Lock, init=False, repr=False
    )

    def record_read(self, *, success: bool, attempts: int = 1) -> None:
        with self._lock:
            self.reads += 1
            if not success:
                self.read_errors += 1
            self.retry_attempts += max(0, attempts - 1)

    def record_write(self, *, success: bool, attempts: int = 1) -> None:
        with self._lock:
            self.writes += 1
            if not success:
                self.write_errors += 1
            self.retry_attempts += max(0, attempts - 1)

    @property
    def total_operations(self) -> int:
        return self.reads + self.writes

    @property
    def error_rate(self) -> float:
        total = self.total_operations
        return (self.read_errors + self.write_errors) / total if total else 0.0

    def snapshot(self) -> dict[str, int | float]:
        with self._lock:
            return {
                "reads": self.reads,
                "read_errors": self.read_errors,
                "writes": self.writes,
                "write_errors": self.write_errors,
                "retry_attempts": self.retry_attempts,
                "total_operations": self.reads + self.writes,
                "error_rate": (
                    (self.read_errors + self.write_errors) / (self.reads + self.writes)
                    if self.reads + self.writes
                    else 0.0
                ),
            }


@dataclass(frozen=True)
class ReadResult:
    route: RouteDecision
    value: str
    attempts: int


@dataclass(frozen=True)
class WriteResult:
    route: RouteDecision
    attempts: int


class OperationFailed(Exception):
    def __init__(self, message: str, route: RouteDecision, attempts: int) -> None:
        super().__init__(message)
        self.route = route
        self.attempts = attempts


class _BoundedDeduplicator:
    """Remember recently applied operation ids and their target."""

    def __init__(self, max_entries: int) -> None:
        if max_entries <= 0:
            raise ValueError("max_entries must be positive")
        self._max_entries = max_entries
        self._lock = threading.Lock()
        self._targets: OrderedDict[str, str] = OrderedDict()
        self.attempts = 0
        self.duplicate_attempts = 0
        self.cross_version_duplicates = 0

    def apply(
        self, operation_id: str, target: str, *, maybe_fail
    ) -> bool:
        """Return True only when this call performed the first effect."""
        with self._lock:
            self.attempts += 1
            previous = self._targets.get(operation_id)
            if previous is not None:
                if previous != target:
                    self.cross_version_duplicates += 1
                    raise CrossVersionWriteError(
                        f"operation {operation_id!r} already applied to {previous!r}"
                    )
                self.duplicate_attempts += 1
                self._targets.move_to_end(operation_id)
                return False

            if maybe_fail():
                raise BackendError("transient backend failure")
            self._targets[operation_id] = target
            while len(self._targets) > self._max_entries:
                self._targets.popitem(last=False)
            return True


class SimulatedDatabase:
    """In-memory adapter used by tests and the acceptance benchmark."""

    def __init__(
        self,
        *,
        failure_rate: float = 0.0,
        max_dedupe_entries: int = 100_000,
        seed: int = 1,
    ) -> None:
        if not 0 <= failure_rate <= 1:
            raise ValueError("failure_rate must be in [0, 1]")
        self._failure_rate = failure_rate
        self._rng = random.Random(seed)
        self._rng_lock = threading.RLock()
        self._dedupe = _BoundedDeduplicator(max_dedupe_entries)
        self.read_attempts = 0
        self.accepted_writes = 0

    def _maybe_fail(self) -> bool:
        if self._failure_rate == 0:
            return False
        with self._rng_lock:
            return self._rng.random() < self._failure_rate

    def read(self, target: str, key: str) -> str:
        with self._rng_lock:
            self.read_attempts += 1
        if self._maybe_fail():
            raise BackendError(f"transient read failure for {key!r} at {target!r}")
        return key

    def write_once(self, target: str, operation_id: str, payload: str) -> None:
        first = self._dedupe.apply(
            operation_id, target, maybe_fail=self._maybe_fail
        )
        if first:
            self.accepted_writes += 1

    @property
    def attempts(self) -> int:
        return self._dedupe.attempts

    @property
    def duplicate_attempts(self) -> int:
        return self._dedupe.duplicate_attempts

    @property
    def cross_version_duplicates(self) -> int:
        return self._dedupe.cross_version_duplicates


class SimulatedMessageBus:
    """Idempotent in-memory publisher with the same dedupe window semantics."""

    def __init__(
        self,
        *,
        failure_rate: float = 0.0,
        max_dedupe_entries: int = 100_000,
        seed: int = 2,
    ) -> None:
        if not 0 <= failure_rate <= 1:
            raise ValueError("failure_rate must be in [0, 1]")
        self._failure_rate = failure_rate
        self._rng = random.Random(seed)
        self._rng_lock = threading.RLock()
        self._dedupe = _BoundedDeduplicator(max_dedupe_entries)
        self.accepted_publishes = 0

    def _maybe_fail(self) -> bool:
        if self._failure_rate == 0:
            return False
        with self._rng_lock:
            return self._rng.random() < self._failure_rate

    def publish_once(self, topic: str, operation_id: str, payload: str) -> None:
        first = self._dedupe.apply(
            operation_id, topic, maybe_fail=self._maybe_fail
        )
        if first:
            self.accepted_publishes += 1

    @property
    def attempts(self) -> int:
        return self._dedupe.attempts

    @property
    def duplicate_attempts(self) -> int:
        return self._dedupe.duplicate_attempts

    @property
    def cross_version_duplicates(self) -> int:
        return self._dedupe.cross_version_duplicates


class Executor:
    """Resolve a request once, then retry only within that pinned lane."""

    def __init__(
        self,
        router: Router,
        database: Database,
        message_bus: MessageBus,
        *,
        metrics: ExecutionMetrics | None = None,
        max_attempts: int = 3,
        max_pinned_requests: int = 50_000,
        retry_window_s: float = 600.0,
    ) -> None:
        if max_attempts <= 0:
            raise ValueError("max_attempts must be positive")
        self.database = database
        self.message_bus = message_bus
        self.metrics = metrics or ExecutionMetrics()
        self.max_attempts = max_attempts
        self.pinner = RequestPinner(
            router,
            max_entries=max_pinned_requests,
            retry_window_s=retry_window_s,
        )

    def read(self, operation_id: str, routing_key: str) -> ReadResult:
        route = self.pinner.pin(operation_id, routing_key)
        attempts = 0
        for attempts in range(1, self.max_attempts + 1):
            try:
                value = self.database.read(route.database, routing_key)
                self.metrics.record_read(success=True, attempts=attempts)
                return ReadResult(route=route, value=value, attempts=attempts)
            except BackendError:
                continue
        self.metrics.record_read(success=False, attempts=attempts)
        raise OperationFailed(
            f"read failed after {attempts} attempts on {route.version!r}",
            route,
            attempts,
        )

    def write(self, operation_id: str, routing_key: str, payload: str) -> WriteResult:
        route = self.pinner.pin(operation_id, routing_key)
        attempts = 0
        for attempts in range(1, self.max_attempts + 1):
            try:
                self.database.write_once(route.database, operation_id, payload)
                self.message_bus.publish_once(
                    route.message_topic, operation_id, payload
                )
                self.metrics.record_write(success=True, attempts=attempts)
                return WriteResult(route=route, attempts=attempts)
            except BackendError:
                continue
        self.metrics.record_write(success=False, attempts=attempts)
        raise OperationFailed(
            f"write failed after {attempts} attempts on {route.version!r}",
            route,
            attempts,
        )
