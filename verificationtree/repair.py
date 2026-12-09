"""局部修复与重试。

修复以扫描得到的精确 :class:`CorruptionLocation` 为输入，从修复源取
回正确块，经叶子摘要校验通过后整块原子写回存储。修复源的瞬时故障
通过指数退避重试覆盖；每个坏块独立调度，单块修复失败不会阻断其它
坏块，也不会影响健康对象的并发读取。
"""

from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Protocol

from .archive import VerificationArchive
from .errors import (
    RepairDeadlineExceeded,
    TransientRepairError,
)
from .scanner import CorruptionLocation
from .tree import digest_leaf


class RepairSource(Protocol):
    def fetch(
        self, object_id: str, block_index: int, expected_hash: str
    ) -> bytes: ...


class ReplicaRepairSource:
    """基于完好副本的修复源，可按坐标注入前 N 次瞬时失败。"""

    def __init__(
        self,
        healthy_blocks: dict[tuple[str, int], bytes],
        flaky_failures: dict[tuple[str, int], int] | None = None,
    ) -> None:
        self._healthy = dict(healthy_blocks)
        self._flaky_remaining = dict(flaky_failures or {})
        self._lock = threading.Lock()
        self.fetch_attempts = 0
        self.injected_failures = 0

    def fetch(
        self, object_id: str, block_index: int, expected_hash: str
    ) -> bytes:
        coordinate = (object_id, block_index)
        with self._lock:
            self.fetch_attempts += 1
            remaining = self._flaky_remaining.get(coordinate, 0)
            if remaining > 0:
                self._flaky_remaining[coordinate] = remaining - 1
                self.injected_failures += 1
                raise TransientRepairError(
                    f"修复源瞬时失败 {object_id}#{block_index}"
                    f"（第 {self.injected_failures} 次注入故障）"
                )
        data = self._healthy[coordinate]
        if digest_leaf(data) != expected_hash:
            raise TransientRepairError(
                f"修复源返回数据与期望摘要不符 {object_id}#{block_index}"
            )
        return data


@dataclass
class RepairOutcome:
    location: CorruptionLocation
    repaired: bool
    attempts: int
    retries: int
    elapsed_ms: float
    errors: list[str] = field(default_factory=list)

    def to_dict(self) -> dict:
        return {
            "location": self.location.to_dict(),
            "repaired": self.repaired,
            "attempts": self.attempts,
            "retries": self.retries,
            "elapsed_ms": round(self.elapsed_ms, 3),
            "errors": self.errors,
        }


@dataclass
class RepairReport:
    outcomes: list[RepairOutcome]
    deadline_ms: float
    started_at: str
    finished_at: str
    elapsed_ms: float
    total_attempts: int
    total_retries: int
    source_stats: dict

    @property
    def repaired_count(self) -> int:
        return sum(1 for outcome in self.outcomes if outcome.repaired)

    @property
    def failed_count(self) -> int:
        return sum(1 for outcome in self.outcomes if not outcome.repaired)

    @property
    def success(self) -> bool:
        return self.failed_count == 0

    @property
    def within_deadline(self) -> bool:
        return self.elapsed_ms <= self.deadline_ms

    @property
    def deadline_exceeded(self) -> bool:
        return self.failed_count > 0 and not self.within_deadline


class RepairManager:
    """按坏块坐标并行修复，瞬时故障指数退避重试，整体受截止时间约束。"""

    def __init__(
        self,
        archive: VerificationArchive,
        source: RepairSource,
        max_attempts: int = 5,
        base_backoff_ms: float = 20.0,
        max_backoff_ms: float = 100.0,
        workers: int = 3,
        deadline_ms: float = 300_000.0,
    ) -> None:
        self.archive = archive
        self.source = source
        self.max_attempts = max_attempts
        self.base_backoff_ms = base_backoff_ms
        self.max_backoff_ms = max_backoff_ms
        self.workers = max(1, workers)
        self.deadline_ms = deadline_ms

    def _backoff_seconds(self, retry_index: int) -> float:
        backoff_ms = min(
            self.max_backoff_ms, self.base_backoff_ms * (2**retry_index)
        )
        return backoff_ms / 1000.0

    def _repair_one(
        self, location: CorruptionLocation, started_monotonic: float
    ) -> RepairOutcome:
        begin = time.monotonic()
        attempts = 0
        errors: list[str] = []
        while attempts < self.max_attempts:
            if (time.monotonic() - started_monotonic) * 1000 > self.deadline_ms:
                errors.append("修复超过 5 分钟截止时间，中止该块修复")
                break
            attempts += 1
            try:
                data = self.source.fetch(
                    location.object_id,
                    location.block_index,
                    location.expected_hash,
                )
            except TransientRepairError as failure:
                errors.append(f"第 {attempts} 次取回失败：{failure}")
                if attempts < self.max_attempts:
                    time.sleep(self._backoff_seconds(attempts - 1))
                continue
            if digest_leaf(data) != location.expected_hash:
                errors.append("取回块摘要校验未通过，重试")
                if attempts < self.max_attempts:
                    time.sleep(self._backoff_seconds(attempts - 1))
                continue
            self.archive.store.replace(
                location.object_id, location.block_index, data
            )
            self.archive.verify_block(location.object_id, location.block_index)
            return RepairOutcome(
                location=location,
                repaired=True,
                attempts=attempts,
                retries=attempts - 1,
                elapsed_ms=(time.monotonic() - begin) * 1000,
                errors=errors,
            )
        return RepairOutcome(
            location=location,
            repaired=False,
            attempts=attempts,
            retries=max(0, attempts - 1),
            elapsed_ms=(time.monotonic() - begin) * 1000,
            errors=errors,
        )

    def repair(self, locations: list[CorruptionLocation]) -> RepairReport:
        wall_started = time.time()
        monotonic_start = time.monotonic()
        if not locations:
            return RepairReport(
                outcomes=[],
                deadline_ms=self.deadline_ms,
                started_at=_utc_iso(wall_started),
                finished_at=_utc_iso(wall_started),
                elapsed_ms=0.0,
                total_attempts=0,
                total_retries=0,
                source_stats=self._source_stats(),
            )
        with ThreadPoolExecutor(max_workers=self.workers) as pool:
            outcomes = list(
                pool.map(
                    lambda location: self._repair_one(
                        location, monotonic_start
                    ),
                    locations,
                )
            )
        wall_finished = time.time()
        elapsed_ms = (time.monotonic() - monotonic_start) * 1000
        total_attempts = sum(outcome.attempts for outcome in outcomes)
        total_retries = sum(outcome.retries for outcome in outcomes)
        return RepairReport(
            outcomes=outcomes,
            deadline_ms=self.deadline_ms,
            started_at=_utc_iso(wall_started),
            finished_at=_utc_iso(wall_finished),
            elapsed_ms=elapsed_ms,
            total_attempts=total_attempts,
            total_retries=total_retries,
            source_stats=self._source_stats(),
        )

    @staticmethod
    def failed_count(outcomes: list[RepairOutcome]) -> int:
        return sum(1 for outcome in outcomes if not outcome.repaired)

    def _source_stats(self) -> dict:
        source = self.source
        if isinstance(source, ReplicaRepairSource):
            return {
                "fetch_attempts": source.fetch_attempts,
                "injected_failures": source.injected_failures,
            }
        return {}


def _utc_iso(epoch_seconds: float) -> str:
    return (
        time.strftime(
            "%Y-%m-%dT%H:%M:%S",
        time.gmtime(epoch_seconds),
    )
        + f".{int((epoch_seconds % 1) * 1_000_000):06d}Z"
    )
