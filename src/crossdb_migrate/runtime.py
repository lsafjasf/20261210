"""Shadow-read comparison and asynchronous dual-write plumbing."""

from __future__ import annotations

import queue
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
from enum import Enum
from typing import Literal, Protocol


OperationKind = Literal["read", "write"]


@dataclass(frozen=True, slots=True)
class Operation:
    kind: OperationKind
    statement: str
    parameters: Mapping[str, object] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.kind not in ("read", "write"):
            raise ValueError(f"unsupported operation kind: {self.kind!r}")
        if not self.statement:
            raise ValueError("statement is required")


class Store(Protocol):
    def execute(self, operation: Operation) -> object:
        """Execute one operation; reads return canonicalizable data."""


def canonical(value: object) -> object:
    """Normalize physical representations without guessing field meaning."""

    if isinstance(value, Mapping):
        return tuple(
            (canonical(key), canonical(item))
            for key, item in sorted(
                value.items(), key=lambda pair: repr(canonical(pair[0]))
            )
        )
    if isinstance(value, (str, bytes, bytearray)):
        if isinstance(value, (bytes, bytearray)):
            return ("bytes", bytes(value).hex())
        return value
    if isinstance(value, Sequence):
        return tuple(canonical(item) for item in value)
    if isinstance(value, (set, frozenset)):
        return tuple(sorted((canonical(item) for item in value), key=repr))
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return format(value.normalize(), "f")
    if isinstance(value, Enum):
        return canonical(value.value)
    if isinstance(value, bool):
        return ("bool", value)
    if isinstance(value, float) and value == 0:
        return 0.0
    return value


@dataclass(frozen=True, slots=True)
class ShadowStats:
    observed: int
    compared: int
    mismatches: int
    errors: int
    dropped: int
    pending: int


class ShadowTraffic:
    """Asynchronously replays reads against the target.

    The caller supplies the already-served primary result, so shadowing never
    adds another read to the production hot path.
    """

    def __init__(
        self,
        target: Store,
        *,
        sample_rate: float = 1.0,
        queue_size: int = 1024,
        comparator: Callable[[object, object], bool] | None = None,
        latency_observer: Callable[[float], None] | None = None,
    ) -> None:
        if not 0 < sample_rate <= 1:
            raise ValueError("sample_rate must be in (0, 1]")
        if queue_size < 1:
            raise ValueError("queue_size must be positive")
        self._target = target
        self._sample_rate = sample_rate
        self._queue: queue.Queue[tuple[Operation, object]] = queue.Queue(queue_size)
        self._comparator = comparator or (
            lambda expected, actual: canonical(expected) == canonical(actual)
        )
        self._latency_observer = latency_observer
        self._lock = threading.Lock()
        self._idle = threading.Condition(self._lock)
        self._observed = 0
        self._compared = 0
        self._mismatches = 0
        self._errors = 0
        self._dropped = 0
        self._pending = 0
        self._seen = 0
        self._sample_credit = 0.0
        self._closed = False
        self._thread = threading.Thread(
            target=self._worker, name="shadow-reader", daemon=True
        )
        self._thread.start()

    def observe_read(self, operation: Operation, expected: object) -> bool:
        if operation.kind != "read":
            raise ValueError("shadow traffic accepts reads only")
        with self._lock:
            if self._closed:
                raise RuntimeError("shadow traffic is closed")
            self._seen += 1
            if self._sample_rate >= 1:
                sampled = True
            else:
                self._sample_credit += self._sample_rate
                sampled = self._sample_credit >= 1
                if sampled:
                    self._sample_credit -= 1
            if not sampled:
                return False
            self._observed += 1
            self._pending += 1
        try:
            self._queue.put_nowait((operation, expected))
        except queue.Full:
            with self._lock:
                self._pending -= 1
                self._dropped += 1
                self._idle.notify_all()
            return False
        return True

    def _worker(self) -> None:
        while True:
            try:
                operation, expected = self._queue.get(timeout=0.1)
            except queue.Empty:
                with self._lock:
                    if self._closed and self._pending == 0:
                        return
                continue
            try:
                started = time.perf_counter()
                actual = self._target.execute(operation)
                if self._latency_observer is not None:
                    self._latency_observer(
                        (time.perf_counter() - started) * 1000
                    )
                with self._lock:
                    self._compared += 1
                    if not self._comparator(expected, actual):
                        self._mismatches += 1
            except Exception:
                with self._lock:
                    self._errors += 1
            finally:
                self._queue.task_done()
                with self._lock:
                    self._pending -= 1
                    self._idle.notify_all()

    def drain(self, timeout: float | None = None) -> bool:
        deadline = None if timeout is None else time.monotonic() + timeout
        with self._idle:
            while self._pending:
                remaining = (
                    None if deadline is None else deadline - time.monotonic()
                )
                if remaining is not None and remaining <= 0:
                    return False
                self._idle.wait(remaining)
        return True

    def stats(self) -> ShadowStats:
        with self._lock:
            return ShadowStats(
                observed=self._observed,
                compared=self._compared,
                mismatches=self._mismatches,
                errors=self._errors,
                dropped=self._dropped,
                pending=self._pending,
            )

    def stop(self, timeout: float = 5.0) -> bool:
        with self._lock:
            self._closed = True
        drained = self.drain(timeout)
        self._thread.join(timeout)
        return drained and not self._thread.is_alive()


@dataclass(frozen=True, slots=True)
class DualWriteStats:
    source_writes: int
    mirrored_writes: int
    failures: int
    pending: int


class DualWriteRouter:
    """Write to the source first, then mirror to the target in order."""

    def __init__(
        self,
        source: Store,
        target: Store,
        *,
        queue_size: int = 2048,
    ) -> None:
        if queue_size < 1:
            raise ValueError("queue_size must be positive")
        self._source = source
        self._target = target
        self._queue: queue.Queue[Operation] = queue.Queue(queue_size)
        self._write_serial = threading.Lock()
        self._lock = threading.Lock()
        self._idle = threading.Condition(self._lock)
        self._source_writes = 0
        self._mirrored = 0
        self._failures = 0
        self._pending = 0
        self._closed = False
        self._thread = threading.Thread(
            target=self._worker, name="dual-writer", daemon=True
        )
        self._thread.start()

    def write(self, operation: Operation) -> object:
        if operation.kind != "write":
            raise ValueError("dual-write router accepts writes only")
        with self._write_serial:
            with self._lock:
                if self._closed:
                    raise RuntimeError("dual-write router is closed")
            result = self._source.execute(operation)
            with self._lock:
                self._source_writes += 1
                self._pending += 1
            self._queue.put(operation)
            return result

    def _worker(self) -> None:
        while True:
            try:
                operation = self._queue.get(timeout=0.1)
            except queue.Empty:
                with self._lock:
                    if self._closed and self._pending == 0:
                        return
                continue
            try:
                self._target.execute(operation)
                with self._lock:
                    self._mirrored += 1
            except Exception:
                with self._lock:
                    self._failures += 1
            finally:
                self._queue.task_done()
                with self._lock:
                    self._pending -= 1
                    self._idle.notify_all()

    def drain(self, timeout: float | None = None) -> bool:
        deadline = None if timeout is None else time.monotonic() + timeout
        with self._idle:
            while self._pending:
                remaining = (
                    None if deadline is None else deadline - time.monotonic()
                )
                if remaining is not None and remaining <= 0:
                    return False
                self._idle.wait(remaining)
        return True

    def stats(self) -> DualWriteStats:
        with self._lock:
            return DualWriteStats(
                source_writes=self._source_writes,
                mirrored_writes=self._mirrored,
                failures=self._failures,
                pending=self._pending,
            )

    def stop(self, timeout: float = 5.0) -> bool:
        with self._write_serial:
            with self._lock:
                self._closed = True
        drained = self.drain(timeout)
        self._thread.join(timeout)
        return drained and not self._thread.is_alive() and self.stats().failures == 0


@dataclass(frozen=True, slots=True)
class DualWriteWindowStatus:
    started_at: float
    base_duration_s: float
    extension_s: float
    expires_at: float
    now: float

    @property
    def total_duration_s(self) -> float:
        return self.base_duration_s + self.extension_s

    @property
    def remaining_s(self) -> float:
        return max(0.0, self.expires_at - self.now)

    @property
    def active(self) -> bool:
        return self.now < self.expires_at


class DualWriteWindow:
    def __init__(
        self,
        base_duration_s: float,
        max_extension_s: float,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if base_duration_s <= 0:
            raise ValueError("base_duration_s must be positive")
        if not 0 <= max_extension_s <= 300:
            raise ValueError("max_extension_s must be at most 300 seconds")
        self._base = base_duration_s
        self._max_extension = max_extension_s
        self._clock = clock
        self._started_at: float | None = None
        self._extension_s = 0.0

    def start(self) -> None:
        if self._started_at is not None:
            raise RuntimeError("dual-write window already started")
        self._started_at = self._clock()

    def extend(self, seconds: float) -> DualWriteWindowStatus:
        if self._started_at is None:
            raise RuntimeError("dual-write window has not started")
        if seconds <= 0:
            raise ValueError("extension must be positive")
        if self._extension_s + seconds > self._max_extension:
            raise ValueError(
                f"extension would exceed the {self._max_extension:.0f}s cap"
            )
        current = self.status()
        if not current.active:
            raise RuntimeError("cannot extend an expired dual-write window")
        self._extension_s += seconds
        return self.status()

    def status(self) -> DualWriteWindowStatus:
        if self._started_at is None:
            raise RuntimeError("dual-write window has not started")
        now = self._clock()
        return DualWriteWindowStatus(
            started_at=self._started_at,
            base_duration_s=self._base,
            extension_s=self._extension_s,
            expires_at=self._started_at + self._base + self._extension_s,
            now=now,
        )
