"""In-memory databases and a cross-generation idempotent commit fence.

``Database`` models one physical endpoint (old or new) with an epoch write
gate: after a generation is fenced it rejects every write, and activation
advances the epoch so stale lease attempts carrying the old epoch are rejected
even if a caller still reaches the endpoint.

``CommitFence`` models the production idempotency ledger (a unique
``request_id`` constraint in the commit ledger / outbox, or an equivalent
decision record). It is generation-agnostic: a retried request may be
routed to either database during convergence, but the fence guarantees the
request produces at most one receipt and one mutation, so dual-write conflicts
are impossible by construction.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field

from .types import Receipt, StaleGenerationError


@dataclass(slots=True)
class Database:
    """A database endpoint that only accepts writes at its current epoch."""

    name: str
    generation: int
    epoch: int = 1
    writable: bool = True
    reachable: bool = True
    _writes: dict[str, Receipt] = field(default_factory=dict)
    _lock: threading.Lock = field(default_factory=threading.Lock)
    apply_count: int = 0
    dedup_hits: int = 0
    rejected_stale_writes: int = 0

    def write(self, request_id: str, value: str, *, epoch: int) -> Receipt:
        with self._lock:
            if not self.writable or epoch != self.epoch:
                self.rejected_stale_writes += 1
                raise StaleGenerationError(
                    f"{self.name} rejects epoch={epoch}, expected={self.epoch}, "
                    f"writable={self.writable}"
                )
            existing = self._writes.get(request_id)
            if existing is not None:
                self.dedup_hits += 1
                return existing
            receipt = Receipt(
                request_id=request_id,
                value=value,
                generation=self.generation,
                epoch=epoch,
            )
            self._writes[request_id] = receipt
            self.apply_count += 1
            return receipt

    def fence(self) -> None:
        with self._lock:
            self.writable = False

    def resume(self) -> None:
        with self._lock:
            self.writable = True

    def activate(self, epoch: int) -> None:
        with self._lock:
            if epoch <= self.epoch:
                raise StaleGenerationError(
                    f"{self.name} epoch must advance from {self.epoch}, "
                    f"got {epoch}"
                )
            self.epoch = epoch
            self.writable = True

    def probe(self) -> bool:
        return self.reachable

    def set_reachable(self, reachable: bool) -> None:
        self.reachable = reachable

    def data(self) -> dict[str, Receipt]:
        with self._lock:
            return dict(self._writes)

    def applied_generations(self) -> set[int]:
        with self._lock:
            return {receipt.generation for receipt in self._writes.values()}


class CommitFence:
    """Global idempotency gate shared by both database generations."""

    def __init__(self) -> None:
        self._receipts: dict[str, Receipt] = {}
        self._store_of_key: dict[str, str] = {}
        self._values: dict[str, str] = {}
        self._stores_touched: dict[str, set[str]] = {}
        self._lock = threading.Lock()
        self.cross_store_replays: int = 0
        self.same_store_replays: int = 0
        self.value_conflicts: int = 0

    def commit(
        self, database: Database, request_id: str, value: str, *, epoch: int
    ) -> Receipt:
        with self._lock:
            existing = self._receipts.get(request_id)
            if existing is not None:
                if self._values[request_id] != value:
                    self.value_conflicts += 1
                if self._store_of_key[request_id] == database.name:
                    self.same_store_replays += 1
                else:
                    self.cross_store_replays += 1
                return existing
            receipt = database.write(request_id, value, epoch=epoch)
            self._receipts[request_id] = receipt
            self._store_of_key[request_id] = database.name
            self._values[request_id] = value
            self._stores_touched[request_id] = {database.name}
            return receipt

    def receipt(self, request_id: str) -> Receipt | None:
        with self._lock:
            return self._receipts.get(request_id)

    def keys_on_multiple_stores(self) -> set[str]:
        """Keys that actually mutated more than one database generation.

        The fence intercepts every replay before it reaches a database, so a
        key can only have one touched store; this stays empty by invariant.
        """
        with self._lock:
            return {
                key
                for key, stores in self._stores_touched.items()
                if len(stores) > 1
            }

    def dual_write_conflicts(self) -> int:
        """Actual dual-write conflicts: multi-store applies or payload clashes."""
        with self._lock:
            multi_store = sum(
                1
                for stores in self._stores_touched.values()
                if len(stores) > 1
            )
            return multi_store + self.value_conflicts

    def unique_keys(self) -> int:
        with self._lock:
            return len(self._receipts)
