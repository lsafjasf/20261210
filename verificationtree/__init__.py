"""校验树局部隔离能力。

对象/子树级校验、根因精确定位、并发隔离读、带退避重试的局部修复。
"""

from .archive import (
    IsolatedReader,
    LegacyWholeTreeReader,
    VerificationArchive,
)
from .errors import (
    CorruptBlockError,
    LegacyWholeTreeError,
    RepairDeadlineExceeded,
    TransientRepairError,
    VerificationError,
)
from .faults import FaultInjector, InjectedFault
from .repair import (
    RepairManager,
    RepairOutcome,
    RepairReport,
    ReplicaRepairSource,
)
from .scanner import CorruptionLocation, ScanResult, TreeScanner
from .storage import BlockStore
from .tree import (
    ObjectTree,
    build_object_tree,
    digest_inner,
    digest_leaf,
)

__all__ = [
    "BlockStore",
    "CorruptBlockError",
    "CorruptionLocation",
    "FaultInjector",
    "InjectedFault",
    "IsolatedReader",
    "LegacyWholeTreeError",
    "LegacyWholeTreeReader",
    "ObjectTree",
    "RepairDeadlineExceeded",
    "RepairManager",
    "RepairOutcome",
    "RepairReport",
    "ReplicaRepairSource",
    "ScanResult",
    "TransientRepairError",
    "TreeScanner",
    "VerificationArchive",
    "VerificationError",
    "build_object_tree",
    "digest_inner",
    "digest_leaf",
]
