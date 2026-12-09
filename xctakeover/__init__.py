"""跨集群事务接管：协调者故障后的确定性定局协议。"""

from .storage import DecisionStore, DurableLog, EffectTable, FenceError, Outcome
from .participant import Participant
from .coordinator import Coordinator, CoordinatorGroup, CoordinatorQuorum

__all__ = [
    "Coordinator",
    "CoordinatorGroup",
    "CoordinatorQuorum",
    "DecisionStore",
    "DurableLog",
    "EffectTable",
    "FenceError",
    "Outcome",
    "Participant",
]
