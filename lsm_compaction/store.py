"""LSM storage engine: memtables, flushes and snapshot point queries."""

from __future__ import annotations

import threading
import time

from .lifecycle import FileState
from .manifest import Manifest, SSTable
from .device import VirtualBlockDevice


class QueryError(RuntimeError):
    """Raised when a point lookup cannot observe a consistent view."""


class LSMStore:
    """Sharded LSM tree backed by an in-memory manifest and SST payloads."""

    def __init__(
        self,
        shard_count: int,
        record_size: int = 113,
        io_bytes_per_second: float = 250_000_000.0,
        device: VirtualBlockDevice | None = None,
        io_yield_seconds: float = 0.0005,
    ) -> None:
        self.shard_count = shard_count
        self.record_size = record_size
        self.io_bytes_per_second = io_bytes_per_second
        self.io_yield_seconds = io_yield_seconds
        self.device = device or VirtualBlockDevice(
            bytes_per_second=io_bytes_per_second,
            queue_depth=4,
        )
        self.manifest = Manifest(shard_count=shard_count)
        self._payloads: dict[int, dict[int, tuple[int, int]]] = {}
        self._memtables: list[dict[int, tuple[int, int]]] = [dict() for _ in range(shard_count)]
        self._mem_locks = [threading.Lock() for _ in range(shard_count)]
        self._memtable_flush_generation = [0 for _ in range(shard_count)]

    def shard_for(self, key: int) -> int:
        return key % self.shard_count

    def simulate_io(self, size_bytes: int) -> None:
        """Charge the virtual device and briefly yield to keep threads fair."""
        if self.device is not None:
            self.device.charge(size_bytes)
        if self.io_yield_seconds > 0:
            time.sleep(self.io_yield_seconds)

    def put(self, key: int, value: int, sequence: int) -> None:
        shard = self.shard_for(key)
        with self._mem_locks[shard]:
            current = self._memtables[shard].get(key)
            if current is None or sequence >= current[0]:
                self._memtables[shard][key] = (sequence, value)

    def flush_memtable(self, shard: int) -> SSTable | None:
        """Flush one shard's memtable to an L0 SST and publish it atomically."""
        with self._mem_locks[shard]:
            if not self._memtables[shard]:
                return None
            payload = dict(self._memtables[shard])
            self._memtables[shard].clear()
            generation = self._memtable_flush_generation[shard]
            self._memtable_flush_generation[shard] = generation + 1

        keys = frozenset(payload)
        table = self.manifest.register_temp(
            shard=shard,
            level=0,
            keys=keys,
            size_bytes=max(1, len(keys) * self.record_size),
            job_id=None,
            parents=(),
        )
        table_payload = dict(payload)
        self.simulate_io(table.size_bytes)
        with self.manifest.lock:
            self.manifest.transition(table.file_id, FileState.ACTIVE)
        self._attach_payload(table.file_id, table_payload)
        return table

    def _attach_payload(self, file_id: int, payload: dict[int, tuple[int, int]]) -> None:
        with self.manifest.lock:
            self._payloads[file_id] = payload

    def _snapshot_read_set(self, shard: int) -> tuple[SSTable, ...]:
        snapshot = self.manifest.current_snapshot()
        if shard >= len(snapshot.active_by_shard):
            return ()
        return snapshot.active_by_shard[shard]

    def get(self, key: int) -> int:
        """Return the newest visible value for a key.

        The file set is snapshotted under the manifest lock; payload reads and
        simulated I/O happen outside the lock so foreground queries are not
        blocked by compaction merges.
        """
        shard = self.shard_for(key)
        with self._mem_locks[shard]:
            mem_hit = self._memtables[shard].get(key)
        tables = self._snapshot_read_set(shard)

        best = mem_hit
        for table in reversed(tables):
            if not table.contains(key):
                continue
            payload = self._payloads.get(table.file_id)
            if payload is None:
                raise QueryError(f"active file {table.file_id} lost its payload")
            candidate = payload[key]
            if best is None or candidate[0] > best[0]:
                best = candidate
        if best is None:
            raise QueryError(f"key {key} not found")
        return best[1]

    def payload_of(self, file_id: int) -> dict[int, tuple[int, int]]:
        return dict(self._payloads[file_id])

    def active_dataset_bytes(self) -> int:
        return self.manifest.active_bytes()

    def merge_payloads(
        self, inputs: list[SSTable]
    ) -> tuple[dict[int, tuple[int, int]], int]:
        """Merge SST payloads keeping the newest (highest sequence) record per key."""
        merged: dict[int, tuple[int, int]] = {}
        scanned = 0
        for table in inputs:
            payload = self._payloads[table.file_id]
            for key, record in payload.items():
                current = merged.get(key)
                if current is None or record[0] > current[0]:
                    merged[key] = record
                scanned += 1
                if scanned % 4096 == 0:
                    time.sleep(0)
        size_bytes = max(1, len(merged) * self.record_size)
        return merged, size_bytes

    def write_compaction_temp(
        self,
        shard: int,
        level: int,
        merged: dict[int, tuple[int, int]],
        size_bytes: int,
        job_id: int,
        parents: list[int],
    ) -> SSTable:
        table = self.manifest.register_temp(
            shard=shard,
            level=level,
            keys=merged.keys(),
            size_bytes=size_bytes,
            job_id=job_id,
            parents=parents,
        )
        self.simulate_io(size_bytes)
        self._attach_payload(table.file_id, merged)
        return table

    def publish_temp(self, table: SSTable) -> None:
        with self.manifest.lock:
            self.manifest.transition(table.file_id, FileState.ACTIVE)

    def publish_compaction_output(
        self,
        shard: int,
        level: int,
        merged: dict[int, tuple[int, int]],
        size_bytes: int,
        job_id: int,
        parents: list[int],
    ) -> SSTable:
        table = self.write_compaction_temp(shard, level, merged, size_bytes, job_id, parents)
        self.publish_temp(table)
        return table
