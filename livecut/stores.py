"""Simulated independent stores: two databases and two message queues.

Each store models IO latency and supports fault injection so the benchmark
can verify retry behaviour and frontdoor write-failure rates. Rows carry a
monotonically increasing revision so conditional writes can prevent silent
primary-key overwrites.
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field


class StoreFault(Exception):
    """Raised when an injected fault interrupts a store operation."""


@dataclass
class Row:
    pk: str
    value: str
    revision: int
    origin: str = "frontdoor"  # "frontdoor" | "backfill" | "foreign"


class SimulatedDB:
    """A key/value database with revision-checked conditional writes."""

    def __init__(self, name: str, op_latency: float = 0.00002):
        self.name = name
        self.op_latency = op_latency
        self._rows: dict[str, Row] = {}
        self._lock = threading.Lock()
        self._faults = 0
        self.applied_ops = 0

    def inject_faults(self, count: int) -> None:
        with self._lock:
            self._faults += count

    def _maybe_fail(self) -> None:
        with self._lock:
            if self._faults > 0:
                self._faults -= 1
                raise StoreFault(f"{self.name}: injected fault")

    def put(self, pk: str, value: str, revision: int, origin: str = "frontdoor") -> bool:
        """Conditional put: applies only when `revision` is strictly newer.

        Returns True when written, False when an equal-or-newer row already
        exists (conflict avoided, no silent overwrite).
        """
        self._maybe_fail()
        time.sleep(self.op_latency)
        with self._lock:
            existing = self._rows.get(pk)
            if existing is not None and existing.revision >= revision:
                return False
            self._rows[pk] = Row(pk=pk, value=value, revision=revision, origin=origin)
            self.applied_ops += 1
            return True

    def force_put(self, pk: str, value: str, revision: int, origin: str = "foreign") -> None:
        """Unconditional write used to plant foreign rows in conflict probes."""
        time.sleep(self.op_latency)
        with self._lock:
            self._rows[pk] = Row(pk=pk, value=value, revision=revision, origin=origin)

    def get(self, pk: str) -> Row | None:
        with self._lock:
            return self._rows.get(pk)

    def scan(self) -> list[Row]:
        with self._lock:
            return sorted(self._rows.values(), key=lambda r: r.pk)

    def count(self) -> int:
        with self._lock:
            return len(self._rows)


@dataclass
class Message:
    msg_id: str
    payload: str
    revision: int
    sequence: int = field(default=0)


class SimulatedMQ:
    """A message queue with idempotent publish and drain semantics."""

    def __init__(self, name: str, op_latency: float = 0.00001):
        self.name = name
        self.op_latency = op_latency
        self._messages: list[Message] = []
        self._seen_ids: set[str] = set()
        self._lock = threading.Lock()
        self._faults = 0
        self._seq = 0

    def inject_faults(self, count: int) -> None:
        with self._lock:
            self._faults += count

    def _maybe_fail(self) -> None:
        with self._lock:
            if self._faults > 0:
                self._faults -= 1
                raise StoreFault(f"{self.name}: injected fault")

    def publish(self, msg_id: str, payload: str, revision: int) -> bool:
        """Idempotent publish: duplicate msg_ids are dropped, not duplicated."""
        self._maybe_fail()
        time.sleep(self.op_latency)
        with self._lock:
            if msg_id in self._seen_ids:
                return False
            self._seq += 1
            self._messages.append(
                Message(msg_id=msg_id, payload=payload, revision=revision, sequence=self._seq)
            )
            self._seen_ids.add(msg_id)
            return True

    def drain(self) -> list[Message]:
        with self._lock:
            return list(self._messages)

    def count(self) -> int:
        with self._lock:
            return len(self._messages)
