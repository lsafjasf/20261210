"""Per-process router with bounded snapshot propagation and request pinning."""

from __future__ import annotations

import threading
import time
from collections import OrderedDict
from dataclasses import dataclass

from .model import RolloutSnapshot, RouteDecision, route_decision
from .store import SnapshotStore


DEFAULT_MAX_CONVERGENCE_S = 8.0


class RouteConflict(ValueError):
    """The same operation id was reused with a different routing key."""


class Router:
    """Caches a control-plane snapshot and refreshes it every sync interval.

    The default interval is 0.5s and intervals above 8s are rejected so that
    a published weight is visible to active traffic before the 10s SLO.
    """

    def __init__(
        self,
        store: SnapshotStore,
        *,
        sync_interval_s: float = 0.5,
        clock=time.monotonic,
    ) -> None:
        if not 0 < sync_interval_s <= DEFAULT_MAX_CONVERGENCE_S:
            raise ValueError(
                f"sync_interval_s must be in (0, {DEFAULT_MAX_CONVERGENCE_S}]"
            )
        self._store = store
        self._sync_interval_s = sync_interval_s
        self._clock = clock
        self._lock = threading.Lock()
        self._snapshot = store.load()
        self._next_refresh = clock()

    @property
    def snapshot(self) -> RolloutSnapshot:
        return self._snapshot

    def refresh(self, *, force: bool = False) -> RolloutSnapshot:
        """Refresh without ever moving backwards to an older generation."""
        now = self._clock()
        with self._lock:
            if not force and now < self._next_refresh:
                return self._snapshot
            loaded = self._store.load()
            if loaded.generation > self._snapshot.generation:
                self._snapshot = loaded
            self._next_refresh = now + self._sync_interval_s
            return self._snapshot

    def begin_request(self, routing_key: str) -> RouteDecision:
        """Pin one request to one immutable snapshot and one deterministic lane."""
        snapshot = self.refresh()
        return route_decision(snapshot, routing_key)

    def wait_for_generation(
        self, generation: int, *, timeout_s: float = DEFAULT_MAX_CONVERGENCE_S
    ) -> RolloutSnapshot:
        """Block until this router itself (not just the store) is caught up."""
        deadline = self._clock() + timeout_s
        while True:
            snapshot = self.refresh(force=True)
            if snapshot.generation >= generation:
                return snapshot
            remaining = deadline - self._clock()
            if remaining <= 0:
                raise TimeoutError(
                    f"router generation {generation} not observed within "
                    f"{timeout_s:.3f}s"
                )
            self._store.wait_for_generation(
                generation, min(remaining, self._sync_interval_s)
            )


@dataclass(frozen=True)
class _PinnedEntry:
    routing_key: str
    decision: RouteDecision
    expires_at: float


class RequestPinner:
    """Bounded retry-window registry: one operation id keeps one lane.

    A client retry can arrive after the rollout weight has changed.  Recomputing
    the route then could duplicate a write across versions, so the first
    decision for an operation id is retained for the configured retry window.
    The LRU bound keeps this extra memory independent of total request volume.
    """

    def __init__(
        self,
        router: Router,
        *,
        max_entries: int = 50_000,
        retry_window_s: float = 600.0,
        clock=time.monotonic,
    ) -> None:
        if max_entries <= 0:
            raise ValueError("max_entries must be positive")
        if retry_window_s <= 0:
            raise ValueError("retry_window_s must be positive")
        self._router = router
        self._max_entries = max_entries
        self._retry_window_s = retry_window_s
        self._clock = clock
        self._lock = threading.Lock()
        self._entries: OrderedDict[str, _PinnedEntry] = OrderedDict()

    def pin(self, operation_id: str, routing_key: str) -> RouteDecision:
        if not operation_id:
            raise ValueError("operation_id must not be empty")
        now = self._clock()
        with self._lock:
            self._purge_expired(now)
            existing = self._entries.get(operation_id)
            if existing is not None:
                if existing.routing_key != routing_key:
                    raise RouteConflict(
                        f"operation {operation_id!r} was pinned to routing key "
                        f"{existing.routing_key!r}, not {routing_key!r}"
                    )
                self._entries.move_to_end(operation_id)
                return existing.decision

            decision = self._router.begin_request(routing_key)
            self._entries[operation_id] = _PinnedEntry(
                routing_key=routing_key,
                decision=decision,
                expires_at=now + self._retry_window_s,
            )
            while len(self._entries) > self._max_entries:
                self._entries.popitem(last=False)
            return decision

    def size(self) -> int:
        with self._lock:
            self._purge_expired(self._clock())
            return len(self._entries)

    def _purge_expired(self, now: float) -> None:
        while self._entries:
            operation_id, entry = next(iter(self._entries.items()))
            if entry.expires_at > now:
                break
            self._entries.pop(operation_id)
