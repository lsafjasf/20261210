"""跨集群事务参与者。

每个参与者对应一个集群上的资源管理器。prepare 阶段把投票与所属
协调者 epoch 落盘；决策阶段通过 epoch 围栏拒绝过期领导者，
并以幂等方式执行 commit / abort，保证效果恰好一次。
"""

from __future__ import annotations

import threading

from .storage import EffectTable, FenceError, Outcome


class Participant:
    def __init__(self, name: str, fail_prepare: bool = False) -> None:
        self.name = name
        self.fail_prepare = fail_prepare
        self._lock = threading.Lock()
        # txn_id -> {"vote": bool, "epoch": int}
        self._prepared: dict[str, dict] = {}
        self._aborted: set[str] = set()
        self.effects = EffectTable()

    def prepare(self, txn_id: str, epoch: int) -> bool:
        """持久化 prepare 投票。返回 False 表示资源侧拒绝（触发 abort）。"""
        with self._lock:
            if txn_id in self._aborted:
                return False
            record = self._prepared.get(txn_id)
            if record is not None:
                # 幂等重传：只接受不低于原 epoch 的领导者。
                if epoch < record["epoch"]:
                    raise FenceError(
                        f"{self.name}: stale prepare epoch {epoch} < {record['epoch']}"
                    )
                return record["vote"]
            vote = not self.fail_prepare
            self._prepared[txn_id] = {"vote": vote, "epoch": epoch}
            return vote

    def has_prepared(self, txn_id: str) -> bool:
        with self._lock:
            return txn_id in self._prepared

    def vote(self, txn_id: str) -> bool:
        with self._lock:
            record = self._prepared.get(txn_id)
            return bool(record and record["vote"])

    def vote_epoch(self, txn_id: str) -> int | None:
        with self._lock:
            record = self._prepared.get(txn_id)
            return None if record is None else record["epoch"]

    def decide(self, txn_id: str, outcome: Outcome, epoch: int) -> bool:
        """执行裁决。返回 True 表示本次实际产生了一次效果。"""
        with self._lock:
            record = self._prepared.get(txn_id)
            if record is not None and epoch < record["epoch"]:
                raise FenceError(
                    f"{self.name}: stale decision epoch {epoch} < {record['epoch']} "
                    f"for {txn_id}"
                )
            if outcome is Outcome.COMMIT and self.effects.contains(txn_id):
                # 提交决策的幂等重放：效果已存在，直接确认不重复执行。
                self._prepared.pop(txn_id, None)
                return False
            if outcome is Outcome.COMMIT:
                if record is None or not record["vote"]:
                    raise RuntimeError(f"{self.name}: cannot commit unprepared/abort-vote {txn_id}")
                applied = self.effects.apply_if_absent(
                    txn_id, {"participant": self.name, "outcome": Outcome.COMMIT}
                )
                self._prepared.pop(txn_id, None)
                return applied
            if record is not None:
                self._prepared.pop(txn_id, None)
            self._aborted.add(txn_id)
            return False

    def prepared_transactions(self) -> set[str]:
        with self._lock:
            return set(self._prepared)

    def effect_count(self) -> int:
        return len(self.effects)
