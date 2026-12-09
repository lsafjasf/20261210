"""损坏扫描与根因精确定位。

扫描器遍历校验树的每一个叶子坐标，对当前块内容做独立摘要比对：

* 不采用"遇错即停"，因此一次扫描能找出 *全部* 坏块；
* 只依据叶子摘要比对，因此只报告真正损坏的坐标，不会产生误报；
* 每个结果携带对象 ID、块索引、节点编号、期望/实际摘要，可直接
  作为修复任务的输入，也可直接用于定位准确率统计。
"""

from __future__ import annotations

from dataclasses import asdict, dataclass

from .archive import VerificationArchive
from .errors import CorruptBlockError


@dataclass(frozen=True)
class CorruptionLocation:
    kind: str
    object_id: str
    block_index: int
    node_id: str
    expected_hash: str
    actual_hash: str
    detail: str = "块内容哈希与校验树叶子不一致"

    @property
    def coordinate(self) -> tuple[str, int]:
        return (self.object_id, self.block_index)

    def to_dict(self) -> dict:
        payload = asdict(self)
        payload["level"] = None
        return payload


@dataclass
class ScanResult:
    locations: list[CorruptionLocation]

    @property
    def is_clean(self) -> bool:
        return not self.locations

    @property
    def coordinates(self) -> list[tuple[str, int]]:
        return [location.coordinate for location in self.locations]

    def objects(self) -> dict[str, list[int]]:
        damaged: dict[str, list[int]] = {}
        for location in self.locations:
            damaged.setdefault(location.object_id, []).append(
                location.block_index
            )
        return damaged


class TreeScanner:
    def __init__(self, archive: VerificationArchive) -> None:
        self.archive = archive

    def scan(self) -> ScanResult:
        findings: list[CorruptionLocation] = []
        for object_id in self.archive.object_ids:
            tree = self.archive.object_trees[object_id]
            for block_index in range(tree.block_count):
                try:
                    self.archive.verify_block(object_id, block_index)
                except CorruptBlockError as failure:
                    findings.append(
                        CorruptionLocation(
                            kind="corrupt_block",
                            object_id=failure.object_id,
                            block_index=failure.block_index,
                            node_id=failure.node_id,
                            expected_hash=failure.expected_hash,
                            actual_hash=failure.actual_hash,
                            detail=failure.detail,
                        )
                    )
        return ScanResult(findings)
