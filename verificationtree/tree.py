"""对象级默克尔校验树。

每个对象由若干固定大小的块组成，块哈希构成叶子，内部节点对子节点
摘要做域分离哈希（``0x01`` 前缀），叶子对块内容哈希（``0x00`` 前缀），
从而避免叶子/内部节点的摘要碰撞混用。

校验树只暴露"按坐标验证"的细粒度接口：单个块验证失败只会产生一个
``CorruptBlockError``，同对象的其它块以及其它对象的子树不受影响。
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field

from .errors import CorruptBlockError

_LEAF_DOMAIN = b"\x00"
_INNER_DOMAIN = b"\x01"


def digest_leaf(data: bytes) -> str:
    """计算块内容的叶子摘要（域分离）。"""
    return hashlib.sha256(_LEAF_DOMAIN + data).hexdigest()


def digest_inner(left: str, right: str) -> str:
    """计算内部节点摘要（域分离）。"""
    hasher = hashlib.sha256()
    hasher.update(_INNER_DOMAIN)
    hasher.update(bytes.fromhex(left))
    hasher.update(bytes.fromhex(right))
    return hasher.hexdigest()


def root_of_leaves(leaf_hashes: list[str]) -> str:
    """由叶子摘要列表向上归并得到对象子树根。"""
    if not leaf_hashes:
        return hashlib.sha256(b"").hexdigest()
    level = list(leaf_hashes)
    while len(level) > 1:
        if len(level) % 2 == 1:
            level.append(level[-1])
        level = [
            digest_inner(level[index], level[index + 1])
            for index in range(0, len(level), 2)
        ]
    return level[0]


@dataclass
class ObjectTree:
    """单个对象的校验子树。"""

    object_id: str
    leaf_hashes: list[str]
    root_hash: str = field(init=False)

    def __post_init__(self) -> None:
        self.root_hash = root_of_leaves(self.leaf_hashes)

    @property
    def block_count(self) -> int:
        return len(self.leaf_hashes)

    def leaf_node_id(self, block_index: int) -> str:
        """叶子节点编号，与验收报告中的 ``L0000xx`` 保持一致。"""
        return f"L{block_index:06d}"

    def expected_leaf(self, block_index: int) -> str:
        return self.leaf_hashes[block_index]

    def verify_block(self, object_id: str, block_index: int, data: bytes) -> None:
        """只验证一个块；失败时抛出携带精确坐标的错误。"""
        actual = digest_leaf(data)
        expected = self.leaf_hashes[block_index]
        if actual != expected:
            raise CorruptBlockError(
                object_id=object_id,
                block_index=block_index,
                expected_hash=expected,
                actual_hash=actual,
                node_id=self.leaf_node_id(block_index),
            )


def build_object_tree(object_id: str, blocks: list[bytes]) -> ObjectTree:
    """根据对象块内容构建校验子树。"""
    return ObjectTree(object_id, [digest_leaf(block) for block in blocks])
