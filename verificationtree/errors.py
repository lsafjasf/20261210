"""校验树局部隔离的错误类型。

所有损坏都以 *精确坐标*（对象 + 块索引）抛出，错误本身携带定位信息，
调用方可以据此隔离单个对象/子树，而不必让整棵校验树失败。
"""

from __future__ import annotations

from dataclasses import dataclass


class VerificationError(Exception):
    """校验树相关错误的基类。"""


@dataclass(frozen=True)
class CorruptBlockError(VerificationError):
    """单个块与其校验树叶子摘要不一致。

    该错误只描述一个损坏坐标，不涉及任何邻居对象或邻居块。
    """

    object_id: str
    block_index: int
    expected_hash: str
    actual_hash: str
    node_id: str
    detail: str = "块内容哈希与校验树叶子不一致"

    def __str__(self) -> str:
        return (
            f"{self.object_id}#{self.block_index} 校验失败（节点 {self.node_id}）："
            f"期望 {self.expected_hash[:12]}… 实际 {self.actual_hash[:12]}…"
        )


class LegacyWholeTreeError(VerificationError):
    """旧策略的整树失败：任意一块损坏即拒绝全部读取。"""

    def __init__(self, first_failure: CorruptBlockError) -> None:
        super().__init__(
            f"整棵校验树在 {first_failure.object_id}#{first_failure.block_index} "
            "校验失败；旧策略中止整树校验并拒绝读取全部对象"
        )
        self.first_failure = first_failure


class TransientRepairError(Exception):
    """修复源的瞬时故障，可通过退避重试恢复。"""


class RepairDeadlineExceeded(VerificationError):
    """修复在规定截止时间（默认 5 分钟）内未完成。"""
