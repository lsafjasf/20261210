"""持久化原语。

所有存储都以线程安全方式模拟集群节点上的本地持久介质：
``DurableLog`` 是仅追加日志（fsync 用锁与可选延迟模拟），
``DecisionStore`` 是唯一裁决记录，``EffectTable`` 保证效果幂等。
"""

from __future__ import annotations

import threading
import time
from enum import Enum


class Outcome(str, Enum):
    COMMIT = "COMMIT"
    ABORT = "ABORT"


class FenceError(Exception):
    """携带过期 epoch 的写入被防御性拒绝。"""


class DurableLog:
    """仅追加的持久日志，append 即等价于一次 fsync。"""

    def __init__(self, fsync_ms: float = 0.0) -> None:
        self._lock = threading.Lock()
        self._records: list[dict] = []
        self._fsync_s = fsync_ms / 1000.0

    def append(self, record: dict) -> int:
        with self._lock:
            if self._fsync_s:
                time.sleep(self._fsync_s)
            seq = len(self._records)
            self._records.append(dict(record))
            return seq

    def snapshot(self) -> list[dict]:
        with self._lock:
            return [dict(r) for r in self._records]

    def __len__(self) -> int:
        with self._lock:
            return len(self._records)


class DecisionStore:
    """事务裁决存储。

    每个事务只能存在一条裁决；重复写入相同裁决视为幂等重放，
    写入冲突裁决会抛出异常，从机制上杜绝双重结论。
    读路径不加锁（CPython 下 dict.get 具备原子性），服务 p99 目标。
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._decisions: dict[str, dict] = {}

    def write_if_absent(self, txn_id: str, outcome: Outcome, epoch: int) -> tuple[dict, bool]:
        with self._lock:
            existing = self._decisions.get(txn_id)
            if existing is not None:
                if existing["outcome"] != outcome:
                    raise RuntimeError(
                        f"conflicting decision for {txn_id}: "
                        f"{existing['outcome']} vs {outcome}"
                    )
                return dict(existing), False
            record = {"txn_id": txn_id, "outcome": outcome, "epoch": epoch}
            self._decisions[txn_id] = record
            return dict(record), True

    def get(self, txn_id: str) -> dict | None:
        record = self._decisions.get(txn_id)
        return None if record is None else dict(record)

    def items(self) -> list[dict]:
        with self._lock:
            return [dict(r) for r in self._decisions.values()]

    def __len__(self) -> int:
        return len(self._decisions)


class EffectTable:
    """提交效果表：同一事务的效果最多执行一次。"""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._effects: dict[str, dict] = {}

    def apply_if_absent(self, txn_id: str, payload: dict) -> bool:
        with self._lock:
            if txn_id in self._effects:
                return False
            self._effects[txn_id] = dict(payload)
            return True

    def contains(self, txn_id: str) -> bool:
        return txn_id in self._effects

    def __len__(self) -> int:
        with self._lock:
            return len(self._effects)
