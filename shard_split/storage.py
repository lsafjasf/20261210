"""Thread-safe in-memory shard storage with generation-aware writes.

A store is a stand-in for a physical database shard.  Writes carry a
generation token; a write whose token is older than the current store
generation is rejected as stale.  Idempotency keys make retried client writes
safe, and monotonic versions give last-writer-wins ordering.
"""

from __future__ import annotations

import enum
import threading
from dataclasses import dataclass, field
from typing import Optional


class WriteOutcome(enum.Enum):
    APPLIED = "applied"
    IDEMPOTENT_HIT = "idempotent_hit"
    STALE_GENERATION = "stale_generation"
    STALE_VERSION = "stale_version"


@dataclass(frozen=True)
class StoreRecord:
    key: str
    value: str
    version: int
    generation: int
    tombstone: bool
    idempotency_key: Optional[str]


@dataclass
class StoreStats:
    records: int = 0
    live: int = 0
    tombstones: int = 0
    client_writes: int = 0
    migration_writes: int = 0
    reconcile_writes: int = 0
    stale_writes_ignored: int = 0
    idempotent_hits: int = 0
    write_token_conflicts: int = 0

    def as_dict(self) -> dict:
        return {
            "records": self.records,
            "live": self.live,
            "tombstones": self.tombstones,
            "client_writes": self.client_writes,
            "migration_writes": self.migration_writes,
            "reconcile_writes": self.reconcile_writes,
            "stale_writes_ignored": self.stale_writes_ignored,
            "idempotent_hits": self.idempotent_hits,
            "write_token_conflicts": self.write_token_conflicts,
        }


@dataclass
class _Entry:
    value: str
    version: int
    generation: int
    tombstone: bool
    idempotency_key: Optional[str]


class ShardStore:
    """A single shard. All operations are serialised by one re-entrant lock."""

    def __init__(self, name: str, *, storage_latency_ms: float = 0.0,
                 storage_jitter_ms: float = 0.0):
        self.name = name
        self.storage_latency_ms = storage_latency_ms
        self.storage_jitter_ms = storage_jitter_ms
        self._lock = threading.RLock()
        self._data: dict[str, _Entry] = {}
        self._generation = 0
        self._idempotency: dict[str, str] = {}
        self.stats = StoreStats()

    @property
    def generation(self) -> int:
        with self._lock:
            return self._generation

    def bump_generation(self, generation: int) -> None:
        with self._lock:
            self._generation = max(self._generation, generation)

    def artificial_delay(self, rng) -> float:
        """Simulate storage I/O latency without holding the shard lock."""
        import time

        if self.storage_latency_ms <= 0.0:
            return 0.0
        delay_ms = self.storage_latency_ms
        if self.storage_jitter_ms:
            delay_ms += rng.uniform(-self.storage_jitter_ms,
                                    self.storage_jitter_ms)
        time.sleep(max(delay_ms, 0.0) / 1000.0)
        return delay_ms

    def write(self, key: str, value: str, *, version: int, generation: int,
              tombstone: bool = False, idempotency_key: Optional[str] = None,
              origin: str = "client", rng=None,
              simulate_latency: bool = True) -> WriteOutcome:
        """Apply a write under generation/version protection.

        ``origin`` is one of ``client``, ``migration`` or ``reconcile`` and
        only drives accounting.  The safety rules are identical for every
        origin: stale generation tokens are rejected, retries with the same
        idempotency key collapse into one effect, and older versions never
        overwrite newer ones.
        """
        if simulate_latency and rng is not None:
            self.artificial_delay(rng)
        with self._lock:
            if generation < self._generation:
                self.stats.stale_writes_ignored += 1
                return WriteOutcome.STALE_GENERATION

            if idempotency_key is not None:
                seen_key = self._idempotency.get(idempotency_key)
                if seen_key == key:
                    self.stats.idempotent_hits += 1
                    return WriteOutcome.IDEMPOTENT_HIT
                if seen_key is not None:
                    self.stats.write_token_conflicts += 1
                    self.stats.stale_writes_ignored += 1
                    return WriteOutcome.STALE_GENERATION

            current = self._data.get(key)
            if current is not None and version < current.version:
                self.stats.stale_writes_ignored += 1
                return WriteOutcome.STALE_VERSION

            entry = _Entry(
                value=value,
                version=version,
                generation=generation,
                tombstone=tombstone,
                idempotency_key=idempotency_key,
            )
            existed = current is not None
            self._data[key] = entry
            if idempotency_key is not None:
                self._idempotency[idempotency_key] = key

            if origin == "migration":
                self.stats.migration_writes += 1
            elif origin == "reconcile":
                self.stats.reconcile_writes += 1
            else:
                self.stats.client_writes += 1
            if not existed:
                self.stats.records += 1
            if tombstone and (current is None or not current.tombstone):
                self.stats.tombstones += 1
                self.stats.live -= 1 if current is not None else 0
            elif not tombstone and (current is None or current.tombstone):
                self.stats.live += 1
                if current is not None and current.tombstone:
                    self.stats.tombstones -= 1
            return WriteOutcome.APPLIED

    def read(self, key: str, *, rng=None,
             simulate_latency: bool = True) -> Optional[StoreRecord]:
        if simulate_latency and rng is not None:
            self.artificial_delay(rng)
        with self._lock:
            entry = self._data.get(key)
            if entry is None:
                return None
            return StoreRecord(
                key=key,
                value=entry.value,
                version=entry.version,
                generation=entry.generation,
                tombstone=entry.tombstone,
                idempotency_key=entry.idempotency_key,
            )

    def snapshot_keys(self) -> list[str]:
        with self._lock:
            return list(self._data.keys())

    def snapshot(self) -> dict[str, StoreRecord]:
        with self._lock:
            return {
                key: StoreRecord(
                    key=key,
                    value=entry.value,
                    version=entry.version,
                    generation=entry.generation,
                    tombstone=entry.tombstone,
                    idempotency_key=entry.idempotency_key,
                )
                for key, entry in self._data.items()
            }

    def stats_snapshot(self) -> dict:
        with self._lock:
            stats = StoreStats(**self.stats.__dict__)
        return stats.as_dict()
