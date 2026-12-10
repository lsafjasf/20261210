"""Frontdoor: the single service entry for all writes.

Modes:
  source  - write to source DB/MQ only (baseline path)
  dual    - write to source and target concurrently; target failures are
            captured into the outbox for the relay to retry, so frontdoor
            writes do not fail when the target is briefly unhealthy
  target  - write to target only (post-cutover)

Every write carries a monotonic revision. Target-side writes are always
conditional (revision-checked), so a stale dual-write or backfill row can
never silently overwrite a newer primary key.
"""

from __future__ import annotations

import itertools
import threading
from concurrent.futures import ThreadPoolExecutor

from .relay import Outbox
from .stores import SimulatedDB, SimulatedMQ, StoreFault


class Frontdoor:
    def __init__(
        self,
        source_db: SimulatedDB,
        target_db: SimulatedDB,
        source_mq: SimulatedMQ,
        target_mq: SimulatedMQ,
        outbox: Outbox,
        max_attempts: int = 3,
    ):
        self.source_db = source_db
        self.target_db = target_db
        self.source_mq = source_mq
        self.target_mq = target_mq
        self.outbox = outbox
        self.max_attempts = max_attempts
        self.mode = "source"
        self._mode_lock = threading.Lock()
        self._revisions = itertools.count(1)
        self._pool = ThreadPoolExecutor(max_workers=8)
        self.writes_total = 0
        self.writes_failed = 0
        self.retries = 0

    def get_mode(self) -> str:
        with self._mode_lock:
            return self.mode

    def set_mode(self, mode: str) -> None:
        with self._mode_lock:
            self.mode = mode

    def write(self, pk: str, value: str) -> bool:
        """Single service entry: one call fans out to DB and MQ per mode."""
        revision = next(self._revisions)
        msg_id = f"evt-{revision}"
        self.writes_total += 1
        mode = self.get_mode()
        if mode == "source":
            self._put_with_retry(self.source_db, pk, value, revision)
            self._publish_with_retry(self.source_mq, msg_id, value, revision)
        elif mode == "dual":
            db_future = self._pool.submit(
                self._put_with_retry, self.source_db, pk, value, revision
            )
            mq_future = self._pool.submit(
                self._publish_with_retry, self.source_mq, msg_id, value, revision
            )
            self._replicate_target(pk, value, revision, msg_id)
            db_future.result()
            mq_future.result()
        else:
            self._put_with_retry(self.target_db, pk, value, revision)
            self._publish_with_retry(self.target_mq, msg_id, value, revision)
        return True

    def _replicate_target(self, pk: str, value: str, revision: int, msg_id: str) -> None:
        """Best-effort synchronous target write; spills to outbox on fault."""
        try:
            self.target_db.put(pk, value, revision)
        except StoreFault:
            self.retries += 1
            self.outbox.enqueue_db(pk, value, revision)
        try:
            self.target_mq.publish(msg_id, value, revision)
        except StoreFault:
            self.retries += 1
            self.outbox.enqueue_mq(msg_id, value, revision)

    def _put_with_retry(self, db: SimulatedDB, pk: str, value: str, revision: int) -> None:
        for attempt in range(self.max_attempts):
            try:
                db.put(pk, value, revision)
                return
            except StoreFault:
                self.retries += 1
                if attempt == self.max_attempts - 1:
                    self.outbox.enqueue_db(pk, value, revision, db=db.name)
                    return

    def _publish_with_retry(self, mq: SimulatedMQ, msg_id: str, value: str, revision: int) -> None:
        for attempt in range(self.max_attempts):
            try:
                mq.publish(msg_id, value, revision)
                return
            except StoreFault:
                self.retries += 1
                if attempt == self.max_attempts - 1:
                    self.outbox.enqueue_mq(msg_id, value, revision, mq=mq.name)
                    return
