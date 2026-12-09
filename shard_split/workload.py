"""Synthetic client workload used to exercise the migration engine.

Workers issue reads and writes through the :class:`ShardMigrator` routing
layer while a migration proceeds concurrently.  Every operation is timed so
the acceptance harness can prove the throughput and p99 latency budgets.
"""

from __future__ import annotations

import random
import threading
import time
from dataclasses import dataclass, field

from .migrator import ShardMigrator


@dataclass
class LoadStats:
    label: str = ""
    operations: int = 0
    reads: int = 0
    writes: int = 0
    errors: int = 0
    error_messages: list = field(default_factory=list)
    query_latency_ms: list = field(default_factory=list)
    read_latency_ms: list = field(default_factory=list)
    write_latency_ms: list = field(default_factory=list)
    start_time: float = 0.0
    end_time: float = 0.0

    @property
    def elapsed_s(self) -> float:
        return max(self.end_time - self.start_time, 1e-9)

    @property
    def throughput_ops_s(self) -> float:
        return self.operations / self.elapsed_s


class LoadWorker(threading.Thread):
    def __init__(self, migrator: ShardMigrator, key_space: int, *,
                 read_ratio: float, duration_s: float, seed: int,
                 stats: LoadStats, delete_ratio: float = 0.0,
                 fixed_prefix: str | None = None,
                 stop_event: threading.Event | None = None):
        super().__init__(daemon=True)
        self.migrator = migrator
        self.key_space = key_space
        self.read_ratio = read_ratio
        self.duration_s = duration_s
        self.seed = seed
        self.stats = stats
        self.delete_ratio = delete_ratio
        self.fixed_prefix = fixed_prefix
        self.stop_event = stop_event or threading.Event()

    def _key(self, rng) -> str:
        index = rng.randrange(self.key_space)
        if self.fixed_prefix:
            return f"{self.fixed_prefix}-{index:08d}"
        return f"key-{index:08d}"

    def run(self) -> None:
        rng = random.Random(self.seed)
        deadline = time.monotonic() + self.duration_s
        local_ops = local_reads = local_writes = local_errors = 0
        query_lat: list[float] = []
        read_lat: list[float] = []
        write_lat: list[float] = []
        messages: list[str] = []
        try:
            while time.monotonic() < deadline and not self.stop_event.is_set():
                key = self._key(rng)
                begin = time.perf_counter()
                if rng.random() < self.read_ratio:
                    self.migrator.client_read(key)
                    elapsed_ms = (time.perf_counter() - begin) * 1000.0
                    local_reads += 1
                    query_lat.append(elapsed_ms)
                    read_lat.append(elapsed_ms)
                else:
                    tombstone = rng.random() < self.delete_ratio
                    version_hint = rng.randrange(1_000_000)
                    idem = f"op-{self.seed}-{local_ops}-{version_hint}"
                    value = "" if tombstone else f"value-{version_hint}"
                    result = self.migrator.client_write(
                        key, value, tombstone=tombstone,
                        idempotency_key=idem)
                    elapsed_ms = (time.perf_counter() - begin) * 1000.0
                    local_writes += 1
                    write_lat.append(elapsed_ms)
                    if not result.accepted:
                        local_errors += 1
                        messages.append(f"write rejected for {key}")
                local_ops += 1
        except Exception as exc:  # pragma: no cover - defensive
            local_errors += 1
            messages.append(repr(exc))
        finally:
            with _STATS_LOCK:
                self.stats.operations += local_ops
                self.stats.reads += local_reads
                self.stats.writes += local_writes
                self.stats.errors += local_errors
                self.stats.error_messages.extend(messages)
                self.stats.query_latency_ms.extend(query_lat)
                self.stats.read_latency_ms.extend(read_lat)
                self.stats.write_latency_ms.extend(write_lat)


_STATS_LOCK = threading.Lock()


def run_load(migrator: ShardMigrator, *, threads: int, key_space: int,
             duration_s: float, read_ratio: float, seed: int,
             label: str = "", delete_ratio: float = 0.0,
             fixed_prefix: str | None = None) -> LoadStats:
    stats = LoadStats(label=label)
    stop_event = threading.Event()
    workers = [
        LoadWorker(
            migrator, key_space,
            read_ratio=read_ratio, duration_s=duration_s,
            seed=seed + i * 1009, stats=stats,
            delete_ratio=delete_ratio, fixed_prefix=fixed_prefix,
            stop_event=stop_event)
        for i in range(threads)
    ]
    stats.start_time = time.monotonic()
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join()
    stats.end_time = time.monotonic()
    return stats
