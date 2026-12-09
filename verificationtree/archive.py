"""归档与读取路径。

同一份归档提供两条读取路径：

* :class:`IsolatedReader` —— 新策略。读取时只校验目标对象/块，单块
  损坏只在该坐标抛出 :class:`CorruptBlockError`，健康对象 100% 可读。
* :class:`LegacyWholeTreeReader` —— 旧策略。读取前必须通过整树预校验，
  任意一块损坏即抛出 :class:`LegacyWholeTreeError` 并拒绝全部对象，
  用于对照复现"局部损坏导致整棵校验树失败"的历史问题。
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field

from .errors import CorruptBlockError, LegacyWholeTreeError
from .storage import BlockStore
from .tree import ObjectTree, build_object_tree, digest_inner


@dataclass
class VerificationArchive:
    """校验树归档：块存储 + 每对象校验子树 + 全局根摘要。"""

    store: BlockStore
    object_trees: dict[str, ObjectTree]
    block_size: int
    root_hash: str = field(init=False)

    @classmethod
    def build(cls, objects: dict[str, list[bytes]], block_size: int) -> "VerificationArchive":
        store = BlockStore()
        trees: dict[str, ObjectTree] = {}
        for object_id in sorted(objects):
            blocks = objects[object_id]
            trees[object_id] = build_object_tree(object_id, blocks)
            for block_index, block in enumerate(blocks):
                store.put(object_id, block_index, block)
        archive = cls(store=store, object_trees=trees, block_size=block_size)
        return archive

    def __post_init__(self) -> None:
        object_roots = [
            self.object_trees[object_id].root_hash
            for object_id in sorted(self.object_trees)
        ]
        if not object_roots:
            self.root_hash = hashlib.sha256(b"empty-archive").hexdigest()
        else:
            self.root_hash = root_of_object_roots(object_roots)

    @property
    def object_ids(self) -> list[str]:
        return sorted(self.object_trees)

    def block_count(self, object_id: str) -> int:
        return self.object_trees[object_id].block_count

    def verify_block(self, object_id: str, block_index: int) -> None:
        """按坐标验证单个块，失败仅影响该坐标。"""
        tree = self.object_trees[object_id]
        tree.verify_block(
            object_id, block_index, self.store.get(object_id, block_index)
        )


def root_of_object_roots(object_roots: list[str]) -> str:
    level = list(object_roots)
    while len(level) > 1:
        if len(level) % 2 == 1:
            level.append(level[-1])
        level = [
            digest_inner(level[index], level[index + 1])
            for index in range(0, len(level), 2)
        ]
    return level[0]


class IsolatedReader:
    """局部隔离读取器：只校验被读取的对象/块。"""

    def __init__(self, archive: VerificationArchive) -> None:
        self.archive = archive

    def read_block(self, object_id: str, block_index: int) -> bytes:
        self.archive.verify_block(object_id, block_index)
        return self.archive.store.get(object_id, block_index)

    def read_object(self, object_id: str) -> bytes:
        tree = self.archive.object_trees[object_id]
        parts: list[bytes] = []
        for block_index in range(tree.block_count):
            parts.append(self.read_block(object_id, block_index))
        return b"".join(parts)

    def is_healthy(self, object_id: str) -> bool:
        tree = self.archive.object_trees[object_id]
        for block_index in range(tree.block_count):
            try:
                self.archive.verify_block(object_id, block_index)
            except CorruptBlockError:
                return False
        return True


class LegacyWholeTreeReader:
    """旧策略读取器：整树预校验，一处失败即拒绝全部读取。"""

    def __init__(self, archive: VerificationArchive) -> None:
        self.archive = archive

    def preflight(self) -> None:
        for object_id in self.archive.object_ids:
            tree = self.archive.object_trees[object_id]
            for block_index in range(tree.block_count):
                try:
                    self.archive.verify_block(object_id, block_index)
                except CorruptBlockError as failure:
                    raise LegacyWholeTreeError(failure) from failure

    def read_object(self, object_id: str) -> bytes:
        self.preflight()
        tree = self.archive.object_trees[object_id]
        return b"".join(
            self.archive.store.get(object_id, index)
            for index in range(tree.block_count)
        )
