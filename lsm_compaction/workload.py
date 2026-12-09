"""Deterministic workload construction for benchmarks and tests."""

from __future__ import annotations

from .lifecycle import FileState
from .store import LSMStore


def _publish_seed_files(
    store: LSMStore,
    records: int,
    shard_count: int,
    files_per_job: int,
    level: int,
    sequence_base: int,
) -> int:
    by_shard: list[list[int]] = [[] for _ in range(shard_count)]
    for key in range(records):
        by_shard[store.shard_for(key)].append(key)

    total_files = 0
    for shard, keys in enumerate(by_shard):
        per_file = max(1, len(keys) // files_per_job)
        for chunk_index in range(files_per_job):
            start = chunk_index * per_file
            end = len(keys) if chunk_index == files_per_job - 1 else start + per_file
            chunk = keys[start:end]
            if not chunk:
                continue
            payload = {
                key: (sequence_base + key, key * 7 + 1)
                for key in chunk
            }
            size_bytes = len(chunk) * store.record_size
            table = store.manifest.register_temp(
                shard=shard,
                level=level,
                keys=chunk,
                size_bytes=size_bytes,
                job_id=None,
                parents=(),
            )
            store._payloads[table.file_id] = payload
            store.manifest.transition(table.file_id, FileState.ACTIVE)
            total_files += 1
    return total_files


def build_seed_store(
    records: int = 80_000,
    shard_count: int = 32,
    files_per_job: int = 79,
    **store_kwargs,
) -> tuple[LSMStore, int]:
    """Create a store seeded with L0 and L1 files ready for compaction.

    Each level holds ``files_per_job`` disjoint active files per shard, giving
    two adjacent-level rounds: L0->L1 and L1->L2.
    """
    store = LSMStore(shard_count=shard_count, **store_kwargs)
    l0_files = _publish_seed_files(store, records, shard_count, files_per_job, 0, 0)
    l1_files = _publish_seed_files(store, records, shard_count, files_per_job, 1, records)
    return store, l0_files + l1_files


def build_single_level_store(
    records: int = 80_000,
    shard_count: int = 32,
    files_per_job: int = 79,
    **store_kwargs,
) -> tuple[LSMStore, int]:
    store = LSMStore(shard_count=shard_count, **store_kwargs)
    files = _publish_seed_files(store, records, shard_count, files_per_job, 0, 0)
    return store, files
