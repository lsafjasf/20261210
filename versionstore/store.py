"""Multi-layer versioned key/value store with a cross-layer global view.

Layers, from newest to oldest:

1. one active mutable :class:`~versionstore.memtable.Memtable` (L0);
2. zero or more immutable sorted-run files created by flush and compaction.

Every write gets a monotonically increasing sequence number. Reads go through
snapshots that pin a sequence number plus the layer set, then search layers
newest-first, so the first hit is the unique latest result and older layers
can never surface stale values or duplicate versions.
"""

from __future__ import annotations

import heapq
import os
import threading

from .compaction import compact_runs
from .manifest import Manifest
from .memtable import Memtable
from .run import Run, RunBuilder
from .snapshot import GlobalView, Snapshot

RUN_PREFIX = "run-"
RUN_SUFFIX = ".sst"


class Store:
    def __init__(self, directory: str, memtable_entries: int = 10_000,
                 compaction_threshold: int = 4, auto_compact: bool = True):
        self.directory = os.path.abspath(directory)
        os.makedirs(self.directory, exist_ok=True)
        self.memtable_entries = memtable_entries
        self.compaction_threshold = compaction_threshold
        self.auto_compact = auto_compact

        self._lock = threading.RLock()
        self._manifest = Manifest.load(self.directory)
        self._next_seqno = self._manifest.next_seqno
        self._memtable = Memtable()
        self._runs: list[Run] = [
            Run.open(self._run_path(run_id), run_id) for run_id in self._manifest.run_ids
        ]
        self._obsolete: dict[int, Run] = {}
        for run_id in self._manifest.obsolete_ids:
            path = self._run_path(run_id)
            if os.path.exists(path):
                self._obsolete[run_id] = Run.open(path, run_id)
        self._next_run_id = max(self._manifest.run_ids + self._manifest.obsolete_ids, default=0) + 1
        self._snapshots: set[Snapshot] = set()
        self._closed = False
        self._compacting = threading.Event()
        self._compaction_thread: threading.Thread | None = None
        self.global_view = GlobalView(self)

    def _run_path(self, run_id: int) -> str:
        return os.path.join(self.directory, f"{RUN_PREFIX}{run_id:010d}{RUN_SUFFIX}")

    # ----------------------------------------------------------------- writes
    def put(self, key: bytes, value: bytes) -> int:
        if value is None:
            raise ValueError("use delete() for tombstones")
        return self._write(key, value)

    def delete(self, key: bytes) -> int:
        return self._write(key, None)

    def _write(self, key: bytes, value: bytes | None) -> int:
        with self._lock:
            if self._closed:
                raise RuntimeError("store is closed")
            seqno = self._next_seqno
            self._next_seqno += 1
            self._memtable.add(key, seqno, value)
            self._manifest.next_seqno = self._next_seqno
            if len(self._memtable) >= self.memtable_entries:
                self._flush_locked()
                if self.auto_compact and len(self._runs) >= self.compaction_threshold:
                    self._schedule_compaction_locked()
            return seqno

    def flush(self) -> None:
        with self._lock:
            if len(self._memtable):
                self._flush_locked()
                self._manifest.save()

    def _flush_locked(self) -> None:
        if not len(self._memtable):
            return
        run_id = self._next_run_id
        self._next_run_id += 1
        builder = RunBuilder(self._run_path(run_id), run_id)
        for key, seqno, value in self._memtable.iter_all():
            builder.add(key, seqno, value)
        run = builder.finish()
        self._runs.insert(0, run)
        self._memtable = Memtable()
        self._manifest.run_ids = [item.run_id for item in self._runs]

    # ------------------------------------------------------------------ reads
    def snapshot(self) -> Snapshot:
        with self._lock:
            if self._closed:
                raise RuntimeError("store is closed")
            layers: list[Memtable | Run] = [self._memtable, *list(self._runs)]
            snap = Snapshot(self, self._next_seqno - 1, layers)
            self._snapshots.add(snap)
            return snap

    def get(self, key: bytes) -> bytes | None:
        return self.global_view.get(key)

    def merge_scan(self, layers, start, end, seqno):
        """Merge per-layer streams into one newest-wins, duplicate-free stream."""
        streams = [layer.scan(start, end, seqno) for layer in layers]
        heap = []
        for stream_id, stream in enumerate(streams):
            iterator = iter(stream)
            try:
                key, entry_seqno, value = next(iterator)
            except StopIteration:
                continue
            heapq.heappush(heap, (key, -entry_seqno, stream_id, value, iterator))
        last_key: bytes | None = None
        while heap:
            key, neg_seqno, stream_id, value, iterator = heapq.heappop(heap)
            if key != last_key:
                last_key = key
                yield key, -neg_seqno, value
            try:
                next_key, next_seqno, next_value = next(iterator)
            except StopIteration:
                continue
            heapq.heappush(heap, (next_key, -next_seqno, stream_id, next_value, iterator))

    # -------------------------------------------------------------- snapshots
    def _release_snapshot(self, snapshot: Snapshot) -> None:
        with self._lock:
            self._snapshots.discard(snapshot)
            self._reap_orphans_locked()

    def _oldest_snapshot_seqno(self) -> int | None:
        if not self._snapshots:
            return None
        return min(snap.seqno for snap in self._snapshots)

    def _pinned_run_ids_locked(self) -> set[int]:
        pinned: set[int] = set()
        for snap in self._snapshots:
            for layer in snap._layers:
                if isinstance(layer, Run):
                    pinned.add(layer.run_id)
        return pinned

    def _reap_orphans_locked(self) -> None:
        pinned = self._pinned_run_ids_locked()
        for run_id in list(self._obsolete):
            if run_id not in pinned:
                self._obsolete.pop(run_id).remove()
        self._manifest.obsolete_ids = list(self._obsolete)

    # -------------------------------------------------------------- compaction
    def _schedule_compaction_locked(self) -> None:
        if self._compacting.is_set():
            return
        self._compacting.set()
        thread = threading.Thread(target=self._compaction_worker, name="vs-compaction", daemon=True)
        self._compaction_thread = thread
        thread.start()

    def _compaction_worker(self) -> None:
        try:
            self.compact()
        finally:
            self._compacting.clear()

    def wait_compaction(self, timeout: float | None = None) -> None:
        thread = self._compaction_thread
        if thread is not None:
            thread.join(timeout)

    def compact(self) -> dict:
        with self._lock:
            if len(self._runs) < 2:
                return {"merged": 0, "discarded": 0}
            inputs = list(self._runs)
            snapshot_seqno = self._oldest_snapshot_seqno()
            run_id = self._next_run_id
            self._next_run_id += 1
            output_path = self._run_path(run_id)

        new_run, discarded = compact_runs(inputs, output_path, run_id, snapshot_seqno)

        with self._lock:
            input_ids = {run.run_id for run in inputs}
            replaced = [run for run in self._runs if run.run_id in input_ids]
            survivors = [run for run in self._runs if run.run_id not in input_ids]
            self._runs = [new_run, *survivors]
            pinned = self._pinned_run_ids_locked()
            for run in replaced:
                if run.run_id in pinned:
                    self._obsolete[run.run_id] = run
                else:
                    run.remove()
            self._manifest.run_ids = [run.run_id for run in self._runs]
            self._manifest.obsolete_ids = list(self._obsolete)
            self._manifest.save()
        return {"merged": len(inputs), "discarded": discarded}

    # ------------------------------------------------------------------ close
    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            thread = self._compaction_thread
        if thread is not None:
            thread.join()
        with self._lock:
            for run in self._runs:
                run.close()
            for run in self._obsolete.values():
                run.close()
            self._manifest.save()

    def __enter__(self) -> "Store":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()
