"""归档块存储。

存储按 ``(object_id, block_index)`` 坐标保存原始块，内部使用可重入锁
保证并发读与修复写之间的线程安全。修复采用整块原子替换：读路径要么
看到旧块、要么看到修复后的新块，绝不会读到半成品。
"""

from __future__ import annotations

import threading
from typing import Iterator

Coordinate = tuple[str, int]


class BlockStore:
    def __init__(self) -> None:
        self._blocks: dict[Coordinate, bytes] = {}
        self._lock = threading.RLock()

    def put(self, object_id: str, block_index: int, data: bytes) -> None:
        with self._lock:
            self._blocks[(object_id, block_index)] = bytes(data)

    def get(self, object_id: str, block_index: int) -> bytes:
        with self._lock:
            return self._blocks[(object_id, block_index)]

    def replace(self, object_id: str, block_index: int, data: bytes) -> None:
        """修复写：整块原子替换。"""
        with self._lock:
            self._blocks[(object_id, block_index)] = bytes(data)

    def contains(self, object_id: str, block_index: int) -> bool:
        with self._lock:
            return (object_id, block_index) in self._blocks

    def object_ids(self) -> list[str]:
        with self._lock:
            seen: dict[str, None] = {}
            for object_id, _ in self._blocks:
                seen.setdefault(object_id, None)
            return sorted(seen)

    def coordinates(self) -> list[Coordinate]:
        with self._lock:
            return sorted(self._blocks)

    def iter_object_blocks(
        self, object_id: str
    ) -> Iterator[tuple[int, bytes]]:
        with self._lock:
            indices = sorted(
                index for (obj, index) in self._blocks if obj == object_id
            )
            snapshot = [(index, self._blocks[(object_id, index)]) for index in indices]
        yield from snapshot
