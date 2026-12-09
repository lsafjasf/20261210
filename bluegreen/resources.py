"""带围栏令牌的共享资源层。

所有可变资源只接受不小于已见最大令牌的写请求；旧实例在所有权
切换后仍持有的过期令牌会被直接拒绝，从数据面杜绝错写（双写）。
真实系统中对应带 fencing 校验的数据库/消息队列/调度存储。
"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from enum import Enum


class StaleTokenError(RuntimeError):
    """写请求携带的围栏令牌已过期，旧实例的写被拒绝。"""


class TaskState(Enum):
    PENDING = "PENDING"
    DONE = "DONE"


class FencedKV:
    """通用键值资源：单调围栏令牌 + owner 身份双重校验。

    规则：
    - token < 已见最大令牌：过期实例，拒绝；
    - token == 最大令牌但 owner 不同：非持有者重放，拒绝；
    - token == 最大令牌且 owner 相同：持有者的合法幂等重试，允许。
    """

    def __init__(self, name: str) -> None:
        self.name = name
        self._lock = threading.Lock()
        self._max_token = 0
        self._max_owner: str | None = None
        self._data: dict[str, object] = {}
        self.stale_write_rejected = 0
        self.write_accepted = 0

    def _gate(self, token: int, owner: str) -> None:
        if token < self._max_token:
            self.stale_write_rejected += 1
            raise StaleTokenError(
                f"{self.name} 拒绝过期令牌 token={token}，已见最大令牌={self._max_token}"
            )
        if token == self._max_token and self._max_token > 0 and owner != self._max_owner:
            self.stale_write_rejected += 1
            raise StaleTokenError(
                f"{self.name} 拒绝非持有者重放 token={token} owner={owner}"
            )
        self._max_token = token
        self._max_owner = owner

    def put(self, token: int, owner: str, key: str, value: object) -> None:
        with self._lock:
            self._gate(token, owner)
            self._data[key] = value
            self.write_accepted += 1

    def get(self, key: str) -> object | None:
        with self._lock:
            return self._data.get(key)

    def items(self) -> list[tuple[str, object]]:
        with self._lock:
            return list(self._data.items())


@dataclass
class TaskRecord:
    task_id: str
    state: TaskState = TaskState.PENDING
    owner: str | None = None
    result: object = None


class TaskStore:
    """任务注册表：领取与完成都经过围栏校验。"""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._max_token = 0
        self._max_owner: str | None = None
        self._tasks: dict[str, TaskRecord] = {}
        self.stale_write_rejected = 0

    def _gate(self, token: int, owner: str, label: str) -> None:
        if token < self._max_token:
            self.stale_write_rejected += 1
            raise StaleTokenError(f"{label}被拒绝：token={token} 已过期")
        if token == self._max_token and self._max_owner is not None and owner != self._max_owner:
            self.stale_write_rejected += 1
            raise StaleTokenError(f"{label}被拒绝：token={token} 非持有者 {owner}")
        self._max_token, self._max_owner = token, owner

    def add(self, token: int, owner: str, task_id: str) -> TaskRecord:
        with self._lock:
            self._gate(token, owner, "任务写入")
            record = self._tasks.setdefault(task_id, TaskRecord(task_id))
            return record

    def claim(self, token: int, owner: str, task_id: str) -> TaskRecord | None:
        with self._lock:
            self._gate(token, owner, "任务领取")
            record = self._tasks.get(task_id)
            if record is None or record.state is TaskState.DONE or record.owner is not None:
                return None
            record.owner = owner
            return record

    def complete(self, token: int, owner: str, task_id: str, result: object) -> TaskRecord:
        with self._lock:
            self._gate(token, owner, "任务完成")
            record = self._tasks[task_id]
            if record.state is TaskState.DONE:
                self.stale_write_rejected += 1
                raise StaleTokenError(f"任务 {task_id} 已完成，拒绝重复副作用")
            record.state = TaskState.DONE
            record.result = result
            return record

    def pending(self) -> list[TaskRecord]:
        with self._lock:
            return [r for r in self._tasks.values() if r.state is TaskState.PENDING]

    def snapshot(self) -> dict[str, TaskRecord]:
        with self._lock:
            return dict(self._tasks)


class IdempotencyTable:
    """请求级幂等表：同一 request_id 的重试不会产生第二次副作用。"""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._max_token = 0
        self._max_owner: str | None = None
        self._results: dict[str, object] = {}
        self.duplicate_blocked = 0
        self.stale_write_rejected = 0

    def begin(self, token: int, owner: str, request_id: str) -> bool:
        """返回 True 表示首次请求可以执行；False 表示重复请求被拦截。"""
        with self._lock:
            if request_id in self._results:
                self.duplicate_blocked += 1
                return False
            if token < self._max_token:
                self.stale_write_rejected += 1
                raise StaleTokenError(f"幂等表写入被拒绝：token={token} 已过期")
            if token == self._max_token and self._max_owner is not None and owner != self._max_owner:
                # 同令牌但来自不同实例：失去所有权的旧实例重放，拒绝副作用
                self.stale_write_rejected += 1
                raise StaleTokenError(f"幂等表拒绝非持有者重放：token={token} owner={owner}")
            self._max_token, self._max_owner = token, owner
            self._results[request_id] = None
            return True

    def finish(self, token: int, owner: str, request_id: str, result: object) -> None:
        with self._lock:
            if token < self._max_token:
                self.stale_write_rejected += 1
                raise StaleTokenError(f"幂等表完成被拒绝：token={token} 已过期")
            if token == self._max_token and self._max_owner is not None and owner != self._max_owner:
                self.stale_write_rejected += 1
                raise StaleTokenError(f"幂等表完成拒绝非持有者：token={token}")
            self._max_token, self._max_owner = token, owner
            self._results[request_id] = result

    def result_of(self, request_id: str) -> object:
        with self._lock:
            return self._results.get(request_id)


@dataclass
class Timer:
    timer_id: str
    fire_at: float
    payload: str
    cancelled: bool = False


class TimerRegistry:
    """定时唤醒注册表：只有当前有效令牌的实例能注册/取消/触发。"""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._max_token = 0
        self._max_owner: str | None = None
        self._timers: dict[str, Timer] = {}
        self.stale_write_rejected = 0

    def _gate(self, token: int, owner: str, label: str) -> None:
        if token < self._max_token:
            self.stale_write_rejected += 1
            raise StaleTokenError(f"{label}被拒绝：token={token} 已过期")
        if token == self._max_token and self._max_owner is not None and owner != self._max_owner:
            self.stale_write_rejected += 1
            raise StaleTokenError(f"{label}被拒绝：token={token} 非持有者 {owner}")
        self._max_token, self._max_owner = token, owner

    def register(self, token: int, owner: str, timer: Timer) -> None:
        with self._lock:
            self._gate(token, owner, "定时器注册")
            self._timers[timer.timer_id] = timer

    def cancel(self, token: int, owner: str, timer_id: str) -> None:
        with self._lock:
            self._gate(token, owner, "定时器取消")
            if timer_id in self._timers:
                self._timers[timer_id].cancelled = True

    def due_timers(self, now: float) -> list[Timer]:
        with self._lock:
            return [
                timer
                for timer in self._timers.values()
                if not timer.cancelled and timer.fire_at <= now
            ]

    def all_timers(self) -> list[Timer]:
        with self._lock:
            return list(self._timers.values())
