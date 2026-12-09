"""In-memory SST file metadata and the thread-safe manifest registry."""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from typing import Iterable

from .lifecycle import FileState, require_transition
from .snapshot import ReadSnapshot


@dataclass
class SSTable:
    """Metadata for one immutable SST file."""

    file_id: int
    shard: int
    level: int
    keys: frozenset[int]
    size_bytes: int
    state: FileState = FileState.TEMP
    created_at: float = field(default_factory=time.monotonic)
    retired_at: float | None = None
    deleted_at: float | None = None
    job_id: int | None = None
    parents: tuple[int, ...] = ()
    min_key: int = 0
    max_key: int = 0

    def __post_init__(self) -> None:
        if self.keys:
            self.min_key = min(self.keys)
            self.max_key = max(self.keys)

    def contains(self, key: int) -> bool:
        return key in self.keys


class Manifest:
    """Authoritative registry tracking every file and its lifecycle state."""

    def __init__(self, shard_count: int = 0) -> None:
        self._lock = threading.RLock()
        self._files: dict[int, SSTable] = {}
        self._next_id = 1
        self.audit_log: list[tuple[float, int, FileState, FileState, int | None]] = []
        self._shard_count = shard_count
        self._active_by_shard: list[list[SSTable]] = [[] for _ in range(shard_count)]
        self._snapshot = ReadSnapshot(
            active_by_shard=tuple(() for _ in range(shard_count)),
            temp_bytes=0,
            active_bytes=0,
            state_counts={state.value: 0 for state in FileState},
        )
        self._temp_bytes = 0
        self._active_bytes = 0
        self._state_counts = {state.value: 0 for state in FileState}

    @property
    def lock(self) -> threading.RLock:
        return self._lock

    def next_file_id(self) -> int:
        with self._lock:
            file_id = self._next_id
            self._next_id += 1
            return file_id

    def register_temp(
        self,
        shard: int,
        level: int,
        keys: Iterable[int],
        size_bytes: int,
        job_id: int | None,
        parents: Iterable[int],
    ) -> SSTable:
        key_set = frozenset(keys)
        with self._lock:
            table = SSTable(
                file_id=self.next_file_id(),
                shard=shard,
                level=level,
                keys=key_set,
                size_bytes=size_bytes,
                job_id=job_id,
                parents=tuple(parents),
            )
            self._files[table.file_id] = table
            self._state_counts[FileState.TEMP.value] += 1
            self._temp_bytes += table.size_bytes
            self._record(table, FileState.TEMP, table.state)
            self._refresh_snapshot()
            return table

    def get(self, file_id: int) -> SSTable:
        with self._lock:
            return self._files[file_id]

    def transition(self, file_id: int, new_state: FileState) -> SSTable:
        with self._lock:
            table = self._files[file_id]
            old_state = table.state
            require_transition(old_state, new_state)
            now = time.monotonic()
            if new_state is FileState.RETIRED:
                table.retired_at = now
            elif new_state is FileState.DELETED:
                table.deleted_at = now
            self._state_counts[old_state.value] -= 1
            self._state_counts[new_state.value] += 1
            if old_state is FileState.TEMP:
                self._temp_bytes -= table.size_bytes
            if new_state is FileState.TEMP:
                self._temp_bytes += table.size_bytes
            if old_state is FileState.ACTIVE:
                self._active_bytes -= table.size_bytes
            if new_state is FileState.ACTIVE:
                self._active_bytes += table.size_bytes
            if old_state is FileState.ACTIVE and new_state is not FileState.ACTIVE:
                self._unindex_active(table)
            table.state = new_state
            if new_state is FileState.ACTIVE and old_state is not FileState.ACTIVE:
                self._index_active(table)
            self._record(table, old_state, new_state)
            self._refresh_snapshot()
            return table

    def _refresh_snapshot(self) -> None:
        shard_count = max(self._shard_count, 1 + max((table.shard for table in self._files.values()), default=-1))
        if shard_count > self._shard_count:
            self._active_by_shard.extend(
                [] for _ in range(shard_count - len(self._active_by_shard))
            )
            self._shard_count = shard_count
        buckets = tuple(tuple(bucket) for bucket in self._active_by_shard)
        self._snapshot = ReadSnapshot(
            active_by_shard=buckets,
            temp_bytes=self._temp_bytes,
            active_bytes=self._active_bytes,
            state_counts=dict(self._state_counts),
        )

    def _index_active(self, table: SSTable) -> None:
        bucket = self._active_by_shard[table.shard]
        index = 0
        for index, existing in enumerate(bucket):
            if (table.level, table.file_id) < (existing.level, existing.file_id):
                bucket.insert(index, table)
                return
        bucket.append(table)

    def _unindex_active(self, table: SSTable) -> None:
        bucket = self._active_by_shard[table.shard]
        bucket.remove(table)

    def current_snapshot(self) -> ReadSnapshot:
        return self._snapshot

    def _record(
        self,
        table: SSTable,
        old_state: FileState,
        new_state: FileState,
    ) -> None:
        self.audit_log.append(
            (time.monotonic(), table.file_id, old_state, new_state, table.job_id)
        )

    def files_in_state(self, state: FileState) -> list[SSTable]:
        return [table for table in self._files.values() if table.state is state]

    def active_files(self, shard: int | None = None) -> list[SSTable]:
        snapshot = self._snapshot
        if shard is None:
            return [table for bucket in snapshot.active_by_shard for table in bucket]
        return list(snapshot.active_by_shard[shard])

    def active_level_files(self, shard: int, level: int) -> list[SSTable]:
        if shard >= len(self._snapshot.active_by_shard):
            return []
        return [
            table
            for table in self._snapshot.active_by_shard[shard]
            if table.level == level
        ]

    def temp_bytes(self) -> int:
        return self._snapshot.temp_bytes

    def active_bytes(self) -> int:
        return self._snapshot.active_bytes

    def state_counts(self) -> dict[str, int]:
        return dict(self._snapshot.state_counts)

    def level_summary(self) -> list[dict[str, int]]:
        buckets: dict[int, dict[str, int]] = {}
        for table in self.active_files():
            bucket = buckets.setdefault(table.level, {"level": table.level, "files": 0, "bytes": 0})
            bucket["files"] += 1
            bucket["bytes"] += table.size_bytes
        return [buckets[level] for level in sorted(buckets)]

    def max_delete_delay(self) -> float:
        with self._lock:
            delays = [
                table.deleted_at - table.retired_at
                for table in self._files.values()
                if table.retired_at is not None and table.deleted_at is not None
            ]
            return max(delays, default=0.0)

    def all_files(self) -> list[SSTable]:
        with self._lock:
            return list(self._files.values())
