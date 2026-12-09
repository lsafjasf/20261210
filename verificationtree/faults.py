"""故障注入。

在不触碰校验树摘要的前提下改写块存储内容，模拟介质坏块。注入过程
使用带种子的 :class:`random.Random`，同种子结果完全可复现；每个对象
的坏块数受 ``max_faults_per_object`` 约束，支持同一对象多块损坏与
多对象同时损坏。
"""

from __future__ import annotations

from dataclasses import dataclass
import random

from .archive import VerificationArchive


@dataclass(frozen=True)
class InjectedFault:
    object_id: str
    block_index: int
    mode: str
    target: str
    detail: str

    @property
    def coordinate(self) -> tuple[str, int]:
        return (self.object_id, self.block_index)

    def to_dict(self) -> dict:
        return {
            "object_id": self.object_id,
            "block_index": self.block_index,
            "mode": self.mode,
            "target": self.target,
            "detail": self.detail,
        }


class FaultInjector:
    def __init__(self, archive: VerificationArchive, seed: int) -> None:
        self.archive = archive
        self.rng = random.Random(seed)

    def _sample_coordinates(
        self, fault_count: int, max_faults_per_object: int
    ) -> list[tuple[str, int]]:
        per_object: dict[str, int] = {}
        object_ids = list(self.archive.object_ids)
        self.rng.shuffle(object_ids)
        shuffled_indices = {
            object_id: self._shuffled_indices(object_id)
            for object_id in object_ids
        }
        pool: list[tuple[str, int]] = []
        # 轮转交错：先在不同对象间铺开，再在同一对象内累积，
        # 保证多对象同时损坏与单对象多块损坏都能被覆盖。
        while len(pool) < fault_count:
            progressed = False
            for object_id in object_ids:
                if per_object.get(object_id, 0) >= max_faults_per_object:
                    continue
                indices = shuffled_indices[object_id]
                used = per_object.get(object_id, 0)
                if used >= len(indices):
                    continue
                pool.append((object_id, indices[used]))
                per_object[object_id] = used + 1
                progressed = True
                if len(pool) == fault_count:
                    break
            if not progressed:
                break
        return pool

    def _shuffled_indices(self, object_id: str) -> list[int]:
        indices = list(range(self.archive.block_count(object_id)))
        self.rng.shuffle(indices)
        return indices

    def _flip_bit(self, data: bytearray) -> str:
        offset = self.rng.randrange(len(data))
        bit = 1 << self.rng.randrange(8)
        data[offset] ^= bit
        return f"翻转字节偏移 [{offset}]"

    def _zero_range(self, data: bytearray) -> str:
        start = self.rng.randrange(len(data))
        max_len = min(32, len(data) - start)
        length = self.rng.randint(1, max(1, max_len))
        for offset in range(start, start + length):
            data[offset] = 0
        return "局部清零"

    def inject(
        self, fault_count: int, max_faults_per_object: int = 2
    ) -> list[InjectedFault]:
        coordinates = self._sample_coordinates(
            fault_count, max_faults_per_object
        )
        faults: list[InjectedFault] = []
        for object_id, block_index in coordinates:
            data = bytearray(
                self.archive.store.get(object_id, block_index)
            )
            mode = self.rng.choice(["bit-flip", "zero-range"])
            if mode == "bit-flip":
                detail = self._flip_bit(data)
            else:
                detail = self._zero_range(data)
            self.archive.store.replace(object_id, block_index, bytes(data))
            faults.append(
                InjectedFault(
                    object_id=object_id,
                    block_index=block_index,
                    mode=mode,
                    target="block",
                    detail=detail,
                )
            )
        faults.sort(key=lambda fault: fault.coordinate)
        return faults
