"""并发读取负载。

健康读取风暴与损坏探测都在这里实现：多线程并发驱动隔离读取器，
任何异常都按坐标记录而不是中断其它线程，从而可以严格统计健康对象
读取成功率，并验证损坏探测不会产生连带错误。
"""

from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field

from .archive import IsolatedReader
from .errors import CorruptBlockError


@dataclass
class StormResult:
    wall_ms: float
    reader_threads: int
    attempts: int
    succeeded: int
    failed: int
    errors: list[dict] = field(default_factory=list)

    @property
    def success_rate(self) -> float:
        return 1.0 if self.attempts == 0 else self.succeeded / self.attempts

    @property
    def throughput_ops_s(self) -> float:
        seconds = self.wall_ms / 1000.0
        return self.attempts / seconds if seconds > 0 else 0.0

    def to_dict(self) -> dict:
        return {
            "wall_ms": round(self.wall_ms, 3),
            "reader_threads": self.reader_threads,
            "attempts": self.attempts,
            "succeeded": self.succeeded,
            "failed": self.failed,
            "success_rate": self.success_rate,
            "errors": self.errors,
            "throughput_ops_s": round(self.throughput_ops_s, 1),
        }


def healthy_read_storm(
    reader: IsolatedReader,
    healthy_object_ids: list[str],
    threads: int,
    rounds_per_thread: int,
    round_sleep_ms: float = 0.0,
) -> StormResult:
    """对健康对象发起并发读取，统计成功率与吞吐（允许吞吐下降）。"""
    if not healthy_object_ids:
        return StormResult(0.0, threads, 0, 0, 0)
    lock = threading.Lock()
    succeeded = 0
    errors: list[dict] = []
    started = time.monotonic()

    def worker(worker_id: int) -> None:
        nonlocal succeeded
        for round_index in range(rounds_per_thread):
            object_id = healthy_object_ids[
                (worker_id + round_index) % len(healthy_object_ids)
            ]
            try:
                reader.read_object(object_id)
                with lock:
                    succeeded += 1
            except Exception as failure:  # noqa: BLE001 - 验收需记录全部异常
                with lock:
                    errors.append(
                        {"object_id": object_id, "error": str(failure)}
                    )
            if round_sleep_ms:
                time.sleep(round_sleep_ms / 1000.0)

    with ThreadPoolExecutor(max_workers=threads) as pool:
        list(pool.map(worker, range(threads)))
    wall_ms = (time.monotonic() - started) * 1000.0
    attempts = threads * rounds_per_thread
    return StormResult(
        wall_ms=wall_ms,
        reader_threads=threads,
        attempts=attempts,
        succeeded=succeeded,
        failed=attempts - succeeded,
        errors=errors,
    )


@dataclass
class ProbeResult:
    probe_threads: int
    corruption_observations: int
    corruption_coords_seen: list[tuple[str, int]]
    unexpected_errors: list[dict]

    def to_dict(self) -> dict:
        return {
            "probe_threads": self.probe_threads,
            "corruption_observations": self.corruption_observations,
            "corruption_coords_seen": [
                list(coordinate) for coordinate in self.corruption_coords_seen
            ],
            "repaired_read_success": 0,
            "unexpected_errors": self.unexpected_errors,
        }


def damaged_read_probe(
    reader: IsolatedReader,
    damaged_object_ids: list[str],
    threads: int,
    iterations: int,
) -> ProbeResult:
    """并发探测损坏对象的每个块：坏块必须得到精确的 CorruptBlockError。"""
    archive = reader.archive
    targets: list[tuple[str, int]] = []
    for object_id in damaged_object_ids:
        tree = archive.object_trees[object_id]
        targets.extend(
            (object_id, block_index)
            for block_index in range(tree.block_count)
        )
    if not targets:
        return ProbeResult(threads, 0, [], [])
    lock = threading.Lock()
    observations = 0
    coords_seen: set[tuple[str, int]] = set()
    unexpected: list[dict] = []

    def worker(worker_id: int) -> None:
        nonlocal observations
        total = iterations * len(targets)
        for step in range(total):
            object_id, block_index = targets[
                (worker_id + step) % len(targets)
            ]
            try:
                reader.read_block(object_id, block_index)
            except CorruptBlockError as failure:
                with lock:
                    observations += 1
                    coords_seen.add(
                        (failure.object_id, failure.block_index)
                    )
            except Exception as failure:  # noqa: BLE001
                with lock:
                    unexpected.append(
                        {
                            "object_id": object_id,
                            "block_index": block_index,
                            "error": str(failure),
                        }
                    )

    with ThreadPoolExecutor(max_workers=threads) as pool:
        list(pool.map(worker, range(threads)))
    return ProbeResult(
        probe_threads=threads,
        corruption_observations=observations,
        corruption_coords_seen=sorted(coords_seen),
        unexpected_errors=unexpected,
    )
