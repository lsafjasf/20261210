"""Rollback-capable online shard-split migration orchestrator.

Phases:

* ``old_only``      - traffic is served solely by the old shard.
* ``dual_write``    - every write goes to both shards; reads stay on old.
* ``migrating``     - dual writes continue while a background worker backfills
                      keys that never received a client write.
* ``cut_over``      - new shard is authoritative; in-flight writes still fan
                      out to both shards so no update is lost.
* ``rolled_back``   - old shard is authoritative again; the new shard stops
                      receiving writes and stale tokens are rejected.

A monotonically increasing generation token is bumped on every transition,
which fences off writes that were queued under an older topology.
"""

from __future__ import annotations

import hashlib
import threading
import time
from dataclasses import dataclass
from typing import Optional

from .storage import ShardStore, WriteOutcome

PHASES = (
    "old_only",
    "dual_write",
    "migrating",
    "cut_over",
    "rolled_back",
)


@dataclass
class PartitionState:
    partition_id: int
    status: str = "pending"
    keys_copied: int = 0
    keys_verified: int = 0
    repairs: int = 0

    def as_dict(self) -> dict:
        return {
            "partition_id": self.partition_id,
            "status": self.status,
            "keys_copied": self.keys_copied,
            "keys_verified": self.keys_verified,
            "repairs": self.repairs,
        }


def partition_for_key(key: str, partition_count: int) -> int:
    digest = hashlib.blake2b(key.encode("utf-8"), digest_size=8).digest()
    return int.from_bytes(digest, "big") % partition_count


@dataclass
class WriteResult:
    accepted: bool
    outcomes: dict
    version: int


class ShardMigrator:
    def __init__(self, old_shard: ShardStore, new_shard: ShardStore, *,
                 partition_count: int = 16,
                 migration_rows_per_second: float = 3000.0,
                 rng=None):
        self.old_shard = old_shard
        self.new_shard = new_shard
        self.partition_count = partition_count
        self.migration_rows_per_second = migration_rows_per_second
        self.rng = rng

        self._lock = threading.RLock()
        self._condition = threading.Condition(self._lock)
        self._phase = "old_only"
        self._generation = 0
        self._version_clock = 0
        self._migrate_stop = threading.Event()
        self._worker: Optional[threading.Thread] = None
        self._migration_started_at: Optional[float] = None
        self._migration_finished_at: Optional[float] = None
        self._last_cutover_ms: Optional[float] = None
        self._last_rollback_ms: Optional[float] = None
        self._partitions = [
            PartitionState(partition_id=i)
            for i in range(partition_count)
        ]
        self._partition_cursor = 0
        self._key_cursor = 0
        self._partition_keys: list[list[str]] = []

    @property
    def phase(self) -> str:
        with self._lock:
            return self._phase

    @property
    def generation(self) -> int:
        with self._lock:
            return self._generation

    def partitions(self) -> list[PartitionState]:
        with self._lock:
            return list(self._partitions)

    def _bump_generation_locked(self) -> int:
        self._generation += 1
        token = self._generation
        self.old_shard.bump_generation(token)
        self.new_shard.bump_generation(token)
        return token

    def _next_version_locked(self) -> int:
        self._version_clock += 1
        return self._version_clock

    def begin_dual_write(self) -> int:
        with self._lock:
            if self._phase != "old_only":
                raise RuntimeError(f"cannot enable dual writes from {self._phase}")
            token = self._bump_generation_locked()
            self._phase = "dual_write"
            self._condition.notify_all()
            return token

    def client_read(self, key: str):
        """Read from the currently authoritative shard."""
        with self._lock:
            phase = self._phase
        if phase == "cut_over":
            return self.new_shard.read(key, rng=self.rng)
        return self.old_shard.read(key, rng=self.rng)

    def client_write(self, key: str, value: str, *, tombstone: bool = False,
                     idempotency_key: Optional[str] = None) -> WriteResult:
        """Route a client write according to the active phase.

        Old shard is always written unless we have fully cut over and the
        window for in-flight dual writes has closed.  During dual write,
        migration and cutover the write fans out to both shards with the
        same version and generation token, giving exactly-once ownership.
        A write that loses a generation-fencing race is transparently retried
        under the current topology so callers never observe a spurious error.
        """
        outcomes: dict[str, WriteOutcome] = {}
        version = 0
        for attempt in range(8):
            with self._lock:
                phase = self._phase
                version = self._next_version_locked()
                retry_key = idempotency_key

            if phase == "old_only":
                outcomes["old-shard"] = self._write_with_fresh_token(
                    self.old_shard, key, value, version, tombstone,
                    retry_key)
            elif phase in ("dual_write", "migrating", "cut_over"):
                primary = (self.new_shard if phase == "cut_over"
                           else self.old_shard)
                secondary = (self.old_shard if phase == "cut_over"
                             else self.new_shard)
                outcomes[primary.name] = self._write_with_fresh_token(
                    primary, key, value, version, tombstone, retry_key)
                outcomes[secondary.name] = self._write_with_fresh_token(
                    secondary, key, value, version, tombstone, retry_key)
            else:  # rolled_back
                outcomes["old-shard"] = self._write_with_fresh_token(
                    self.old_shard, key, value, version, tombstone,
                    retry_key)

            rejected = {WriteOutcome.STALE_GENERATION,
                        WriteOutcome.STALE_VERSION}
            if not rejected.intersection(outcomes.values()):
                break

        accepted = any(o == WriteOutcome.APPLIED
                       or o == WriteOutcome.IDEMPOTENT_HIT
                       for o in outcomes.values())
        return WriteResult(accepted=accepted, outcomes=outcomes,
                           version=version)

    def _write_with_fresh_token(self, shard: ShardStore, key: str,
                                value: str, version: int,
                                tombstone: bool,
                                idempotency_key: Optional[str]
                                ) -> WriteOutcome:
        """Write to one shard, refreshing the token if a flip raced us."""
        with self._lock:
            token = self._generation
        return shard.write(
            key, value, version=version, generation=token,
            tombstone=tombstone, idempotency_key=idempotency_key,
            origin="client", rng=self.rng)

    def start_migration(self) -> None:
        with self._lock:
            if self._phase not in ("dual_write", "migrating"):
                raise RuntimeError(
                    f"migration requires dual writes, phase={self._phase}")
            if self._worker is not None and self._worker.is_alive():
                return
            self._phase = "migrating"
            self._partition_keys = []
            self._migrate_stop.clear()
            self._migration_started_at = time.monotonic()
            self._migration_finished_at = None
            self._worker = threading.Thread(
                target=self._migration_loop, name="shard-migration",
                daemon=True)
            self._worker.start()

    def is_migration_complete(self) -> bool:
        with self._lock:
            worker = self._worker
            if worker is None:
                return True
            return not worker.is_alive()

    def _migration_loop(self) -> None:
        while not self._migrate_stop.is_set():
            batch = self._next_migration_batch()
            if batch is None:
                with self._lock:
                    self._migration_finished_at = time.monotonic()
                    for partition in self._partitions:
                        if partition.status in ("pending", "copying"):
                            partition.status = "copied"
                return
            batch_interval = len(batch) / self.migration_rows_per_second
            for key in batch:
                if self._migrate_stop.is_set():
                    return
                self._copy_one_key(key)
            self._migrate_stop.wait(batch_interval)

    def _build_partition_plan_locked(self) -> None:
        self._partition_cursor = 0
        self._key_cursor = 0
        self._partition_keys = [[] for _ in range(self.partition_count)]
        for key in sorted(self.old_shard.snapshot_keys()):
            partition_id = partition_for_key(key, self.partition_count)
            self._partition_keys[partition_id].append(key)

    def _next_migration_batch(self, batch_size: int = 256):
        with self._lock:
            if not self._partition_keys:
                self._build_partition_plan_locked()
            while self._partition_cursor < self.partition_count:
                partition = self._partitions[self._partition_cursor]
                keys = self._partition_keys[self._partition_cursor]
                if self._key_cursor >= len(keys):
                    partition.status = "copied"
                    self._partition_cursor += 1
                    self._key_cursor = 0
                    continue
                partition.status = "copying"
                partition_id = self._partition_cursor
                start = self._key_cursor
                end = min(start + batch_size, len(keys))
                batch = [(partition_id, keys[index])
                         for index in range(start, end)]
                self._key_cursor = end
                return batch
            return None

    def _copy_one_key(self, item: tuple[int, str]) -> None:
        partition_id, key = item
        record = self.old_shard.read(key, rng=self.rng,
                                     simulate_latency=False)
        if record is None:
            return
        with self._lock:
            token = self._generation
        outcome = self.new_shard.write(
            record.key, record.value, version=record.version,
            generation=token, tombstone=record.tombstone,
            idempotency_key=None, origin="migration", rng=self.rng,
            simulate_latency=False)
        with self._lock:
            partition = self._partitions[partition_id]
            if outcome == WriteOutcome.APPLIED:
                partition.keys_copied += 1
            partition.keys_verified += 1

    def wait_for_migration(self, timeout: Optional[float] = None) -> bool:
        deadline = None if timeout is None else time.monotonic() + timeout
        worker = self._worker
        if worker is None:
            return True
        remaining = None
        if deadline is not None:
            remaining = max(deadline - time.monotonic(), 0.0)
        worker.join(remaining)
        return not worker.is_alive()

    def verify_and_repair(self) -> int:
        """Compare both shards and repair any lagging new-shard record."""
        repairs = 0
        old_snapshot = self.old_shard.snapshot()
        with self._lock:
            token = self._generation
        for key, old_record in old_snapshot.items():
            new_record = self.new_shard.read(key, rng=self.rng,
                                             simulate_latency=False)
            needs_repair = (
                new_record is None
                or new_record.version < old_record.version
                or new_record.tombstone != old_record.tombstone
                or new_record.value != old_record.value
            )
            if not needs_repair:
                continue
            outcome = self.new_shard.write(
                old_record.key, old_record.value,
                version=old_record.version, generation=token,
                tombstone=old_record.tombstone,
                idempotency_key=None, origin="reconcile", rng=self.rng,
                simulate_latency=False)
            if outcome == WriteOutcome.APPLIED:
                repairs += 1
                partition_id = partition_for_key(key, self.partition_count)
                with self._lock:
                    self._partitions[partition_id].repairs += 1
        return repairs

    def cut_over(self) -> float:
        """Switch authority to the new shard; returns elapsed milliseconds.

        Backfill and reconciliation must already be complete; the timed
        section only performs the generation-bumped routing flip so the
        10-second switch budget is dominated by nothing but the flip.
        """
        start = time.monotonic()
        with self._lock:
            if self._phase not in ("dual_write", "migrating"):
                raise RuntimeError(
                    f"cannot cut over from phase {self._phase}")
            if not self.is_migration_complete():
                raise RuntimeError("backfill is still running")
            token = self._bump_generation_locked()
            self._phase = "cut_over"
            for partition in self._partitions:
                partition.status = "cut_over"
            self._condition.notify_all()
        elapsed_ms = (time.monotonic() - start) * 1000.0
        self._last_cutover_ms = elapsed_ms
        return elapsed_ms

    def roll_back(self) -> float:
        """Return authority to the old shard; returns elapsed milliseconds."""
        start = time.monotonic()
        self._migrate_stop.set()
        worker = self._worker
        if worker is not None and worker.is_alive():
            worker.join(timeout=1.0)
        with self._lock:
            if self._phase == "rolled_back":
                self._last_rollback_ms = (time.monotonic() - start) * 1000.0
                return self._last_rollback_ms
            token = self._bump_generation_locked()
            self._phase = "rolled_back"
            for partition in self._partitions:
                partition.status = "rolled_back"
            self._condition.notify_all()
        elapsed_ms = (time.monotonic() - start) * 1000.0
        self._last_rollback_ms = elapsed_ms
        return elapsed_ms

    @property
    def last_cutover_ms(self) -> Optional[float]:
        return self._last_cutover_ms

    @property
    def last_rollback_ms(self) -> Optional[float]:
        return self._last_rollback_ms

    def migration_duration_ms(self) -> Optional[float]:
        if self._migration_started_at is None:
            return None
        end = self._migration_finished_at or time.monotonic()
        return (end - self._migration_started_at) * 1000.0
