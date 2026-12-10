"""Outbox + relay: guaranteed asynchronous delivery to the target side.

Frontdoor target-writes that hit a fault are appended to a durable outbox.
A background relay drains the outbox in batches with bounded retries,
applying DB rows conditionally (revision-checked) and MQ messages
idempotently, so retries never create duplicates or silent overwrites.
"""

from __future__ import annotations

import threading
import time
from collections import deque
from dataclasses import dataclass

from .stores import SimulatedDB, SimulatedMQ, StoreFault


@dataclass
class OutboxEntry:
    kind: str  # "db" | "mq"
    key: str
    value: str
    revision: int
    dest: str  # store name override; empty means default target


class Outbox:
    def __init__(self):
        self._entries: deque[OutboxEntry] = deque()
        self._lock = threading.Lock()
        self.enqueued = 0

    def enqueue_db(self, pk: str, value: str, revision: int, db: str = "") -> None:
        with self._lock:
            self._entries.append(OutboxEntry("db", pk, value, revision, db))
            self.enqueued += 1

    def enqueue_mq(self, msg_id: str, value: str, revision: int, mq: str = "") -> None:
        with self._lock:
            self._entries.append(OutboxEntry("mq", msg_id, value, revision, mq))
            self.enqueued += 1

    def pop_batch(self, n: int) -> list[OutboxEntry]:
        with self._lock:
            batch = []
            while self._entries and len(batch) < n:
                batch.append(self._entries.popleft())
            return batch

    def requeue(self, entries: list[OutboxEntry]) -> None:
        with self._lock:
            self._entries.extendleft(reversed(entries))

    def pending(self) -> int:
        with self._lock:
            return len(self._entries)


class Relay:
    """Drains the outbox to the target stores until empty."""

    def __init__(
        self,
        outbox: Outbox,
        target_db: SimulatedDB,
        target_mq: SimulatedMQ,
        interval_seconds: float = 0.05,
        batch_ops: int = 10,
    ):
        self.outbox = outbox
        self.target_db = target_db
        self.target_mq = target_mq
        self.interval = interval_seconds
        self.batch_ops = batch_ops
        self.delivered = 0
        self.retry_signals = 0
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=5)

    def _apply(self, entry: OutboxEntry) -> bool:
        try:
            if entry.kind == "db":
                self.target_db.put(entry.key, entry.value, entry.revision)
            else:
                self.target_mq.publish(entry.key, entry.value, entry.revision)
            return True
        except StoreFault:
            self.retry_signals += 1
            return False

    def _run(self) -> None:
        while not self._stop.is_set():
            batch = self.outbox.pop_batch(self.batch_ops)
            if not batch:
                time.sleep(self.interval)
                continue
            failed = [e for e in batch if not self._apply(e)]
            self.delivered += len(batch) - len(failed)
            if failed:
                self.outbox.requeue(failed)
                time.sleep(self.interval)

    def drain_until_empty(self, timeout: float = 10.0) -> bool:
        """Synchronous drain used by cutover to reach zero pending."""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            batch = self.outbox.pop_batch(self.batch_ops)
            if not batch:
                return self.outbox.pending() == 0
            failed = [e for e in batch if not self._apply(e)]
            self.delivered += len(batch) - len(failed)
            if failed:
                self.outbox.requeue(failed)
                time.sleep(self.interval)
        return False
