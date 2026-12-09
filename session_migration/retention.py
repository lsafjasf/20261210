from __future__ import annotations

import heapq
import threading
from dataclasses import dataclass

from .models import RETENTION_DELAY_S, ReapedBatch, RetentionItem, time_ns
from .store import SessionStore


class RetentionQueue:
    """Delayed cleanup ledger with injectable clocks for deterministic tests."""

    def __init__(self, delay_s: float = RETENTION_DELAY_S) -> None:
        self.delay_ns = int(delay_s * 1_000_000_000)
        self._items: list[RetentionItem] = []
        self._lock = threading.Lock()
        self.scheduled_count = 0
        self.scheduled_bytes = 0

    def schedule(
        self,
        session_id: str,
        instance_id: str,
        size_bytes: int,
        *,
        now_ns: int | None = None,
        delay_s: float | None = None,
    ) -> RetentionItem:
        scheduled_at = time_ns() if now_ns is None else now_ns
        delay = self.delay_ns if delay_s is None else int(delay_s * 1_000_000_000)
        item = RetentionItem(
            session_id=session_id,
            instance_id=instance_id,
            scheduled_at_ns=scheduled_at,
            due_at_ns=scheduled_at + delay,
            size_bytes=max(0, size_bytes),
        )
        with self._lock:
            heapq.heappush(self._items, (item.due_at_ns, item.session_id, item))
            self.scheduled_count += 1
            self.scheduled_bytes += item.size_bytes
        return item

    def pending_count(self) -> int:
        with self._lock:
            return len(self._items)

    def pending_bytes(self) -> int:
        with self._lock:
            return sum(item.size_bytes for _, _, item in self._items)

    def due_items(self, now_ns: int) -> list[RetentionItem]:
        with self._lock:
            return [item for due_at, _, item in self._items if due_at <= now_ns]

    def has_due(self, now_ns: int) -> bool:
        with self._lock:
            return bool(self._items and self._items[0][0] <= now_ns)

    def reap_due(
        self,
        now_ns: int,
        store: SessionStore | None = None,
    ) -> ReapedBatch:
        batch = ReapedBatch()
        with self._lock:
            while self._items and self._items[0][0] <= now_ns:
                _, _, item = heapq.heappop(self._items)
                removed = True
                if store is not None:
                    removed = store.remove_session(item.session_id) is not None
                if removed:
                    batch.removed.append(item.session_id)
                    batch.removed_bytes += item.size_bytes
        return batch

    def next_due_at_ns(self) -> int | None:
        with self._lock:
            return self._items[0][0] if self._items else None
