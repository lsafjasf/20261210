"""所有权状态机与围栏令牌。

真实系统中本模块对应 etcd/ZooKeeper/关系库事务行；这里以进程内
CAS 存储演示同样的语义：任意时刻只有一个实例持有 ACTIVE 所有权，
每次状态变迁都产生严格单调递增的 epoch（围栏令牌）。
"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from enum import Enum


class Phase(Enum):
    ACTIVE = "ACTIVE"
    DRAINING = "DRAINING"
    STANDBY = "STANDBY"


class OwnershipError(RuntimeError):
    """所有权前置条件不满足，例如令牌过期或重复交接。"""


@dataclass(frozen=True)
class Ownership:
    owner: str
    phase: Phase
    epoch: int


@dataclass
class OwnershipStore:
    """单分片所有权存储；多分片部署时每个分片一份记录。"""

    shard: str = "default"
    _record: Ownership | None = None
    _cond: threading.Condition = field(default_factory=threading.Condition)

    def read(self) -> Ownership | None:
        with self._cond:
            return self._record

    def _cas(self, expected: Ownership | None, next_record: Ownership) -> Ownership:
        with self._cond:
            if self._record != expected:
                raise OwnershipError(
                    f"shard={self.shard} 所有权已被其他参与者修改，CAS 失败"
                )
            self._record = next_record
            self._cond.notify_all()
            return next_record

    def initial_activate(self, instance_id: str) -> Ownership:
        with self._cond:
            if self._record is not None:
                raise OwnershipError("所有权已初始化，不能重复激活")
            self._record = Ownership(instance_id, Phase.ACTIVE, epoch=1)
            self._cond.notify_all()
            return self._record

    def begin_handoff(self, old: str, new: str) -> Ownership:
        """ACTIVE(old) -> DRAINING(old)：旧实例开始排空，新实例进入预热。"""
        current = self.read()
        self._validate_owner(current, old, Phase.ACTIVE)
        return self._cas(
            current,
            Ownership(old, Phase.DRAINING, current.epoch + 1),
        )

    def commit_cutover(self, old: str, new: str) -> Ownership:
        """DRAINING(old) -> ACTIVE(new)：单点提交，切换在此刻生效。"""
        current = self.read()
        self._validate_owner(current, old, Phase.DRAINING)
        return self._cas(
            current,
            Ownership(new, Phase.ACTIVE, current.epoch + 1),
        )

    def rollback(self, old: str, new: str) -> Ownership:
        """接管失败时回退：DRAINING(old) 或 ACTIVE(new) -> ACTIVE(old)。

        回退同样分配新 epoch，使新实例持有的令牌立即失效，避免脑裂。
        """
        current = self.read()
        if current is None:
            raise OwnershipError("无所有权记录，无法回退")
        if current.phase == Phase.DRAINING and current.owner == old:
            return self._cas(
                current,
                Ownership(old, Phase.ACTIVE, current.epoch + 1),
            )
        if current.phase == Phase.ACTIVE and current.owner == new:
            return self._cas(
                current,
                Ownership(old, Phase.ACTIVE, current.epoch + 1),
            )
        raise OwnershipError(f"当前状态 {current} 不允许回退到 {old}")

    def wait_phase(
        self,
        phase: Phase,
        owner: str | None = None,
        timeout: float = 10.0,
    ) -> Ownership:
        with self._cond:
            def matched() -> bool:
                record = self._record
                return (
                    record is not None
                    and record.phase == phase
                    and (owner is None or record.owner == owner)
                )

            if not self._cond.wait_for(matched, timeout=timeout):
                raise TimeoutError(f"等待 {phase}/{owner} 超时（{timeout}s）")
            return self._record  # type: ignore[return-value]

    @staticmethod
    def _validate_owner(
        record: Ownership | None,
        expected_owner: str,
        expected_phase: Phase,
    ) -> None:
        if record is None:
            raise OwnershipError("所有权尚未初始化")
        if record.owner != expected_owner or record.phase != expected_phase:
            raise OwnershipError(
                f"期望 {expected_owner}/{expected_phase}，实际 {record.owner}/{record.phase}"
            )
