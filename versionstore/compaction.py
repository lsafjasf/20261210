"""Snapshot-aware merge compaction.

Input streams are already sorted by ``(key, seqno)``. A heap merges them in
that order and consecutive versions of the same key are collapsed so that:

* versions newer than every active snapshot are reduced to a single latest
  version, with tombstones dropped entirely;
* versions still needed by an active snapshot are retained at one per key,
  again with obsolete tombstones removed.

The merge streams entries one record at a time and the builder spills blocks of
a few KiB, so compaction does not materialize the whole key space in memory.
"""

from __future__ import annotations

import heapq
from collections.abc import Iterable, Iterator

from .run import Run, RunBuilder


def merge_entries(streams: Iterable[Iterable[tuple[bytes, int, bytes | None]]]
                  ) -> Iterator[tuple[bytes, int, bytes | None]]:
    heap: list[tuple[bytes, int, int, bytes | None, Iterator]] = []
    for stream_id, stream in enumerate(streams):
        iterator = iter(stream)
        try:
            key, seqno, value = next(iterator)
        except StopIteration:
            continue
        heapq.heappush(heap, (key, seqno, stream_id, value, iterator))
    while heap:
        key, seqno, stream_id, value, iterator = heapq.heappop(heap)
        yield key, seqno, value
        try:
            next_key, next_seqno, next_value = next(iterator)
        except StopIteration:
            continue
        heapq.heappush(heap, (next_key, next_seqno, stream_id, next_value, iterator))


def compact_runs(runs: list[Run], output_path: str, run_id: int,
                 snapshot_seqno: int | None = None) -> tuple[Run, int]:
    """Compact ``runs`` into one new run.

    ``snapshot_seqno`` is the smallest sequence number among active snapshots;
    ``None`` means no snapshot is active and full collapse is legal.
    Returns the new run and the number of input entries that were discarded.
    """
    streams = [run.iter_all() for run in runs]
    builder = RunBuilder(output_path, run_id)
    discarded = 0
    current_key: bytes | None = None
    latest: tuple[int, bytes | None] | None = None
    snapshot_latest: tuple[int, bytes | None] | None = None

    def flush_key() -> None:
        nonlocal discarded, snapshot_latest, latest
        if current_key is None:
            return
        if snapshot_seqno is None:
            if latest is not None and latest[1] is not None:
                builder.add(current_key, latest[0], latest[1])
            else:
                discarded += 1
        else:
            if snapshot_latest is not None and snapshot_latest[1] is not None:
                builder.add(current_key, snapshot_latest[0], snapshot_latest[1])
            if latest is not None and latest[0] > snapshot_seqno and latest[1] is not None:
                builder.add(current_key, latest[0], latest[1])
            if snapshot_latest is None and latest is None:
                discarded += 1
        snapshot_latest = None
        latest = None

    for key, seqno, value in merge_entries(streams):
        if key != current_key:
            flush_key()
            current_key = key
        latest = (seqno, value)
        if snapshot_seqno is not None and seqno <= snapshot_seqno:
            snapshot_latest = (seqno, value)
    flush_key()
    new_run = builder.finish()
    input_count = sum(run.entry_count for run in runs)
    discarded = input_count - new_run.entry_count
    return new_run, discarded
