from __future__ import annotations

import threading
import time
from enum import Enum


class Mode(str, Enum):
    NORMAL = "normal"
    ECO = "eco"


class Governor:
    """按请求活动在常规模式与节能模式之间切换。

    - 常规模式：以 ``normal_interval`` 高频唤醒，保证吞吐与 p99。
    - 节能模式：空闲超过 ``idle_timeout`` 后切换，以 ``eco_interval`` 低频
      唤醒，压低后台唤醒次数与空闲 CPU。
    - 节能模式下一旦出现请求，立即切回常规模式，并记录恢复截止时间
      （``recovery_budget``，默认 100 ms），用于校验恢复基线耗时。
    """

    def __init__(
        self,
        idle_timeout: float = 0.5,
        normal_interval: float = 0.02,
        eco_interval: float = 0.2,
        recovery_budget: float = 0.1,
        clock=time.monotonic,
    ) -> None:
        if normal_interval <= 0 or eco_interval <= 0:
            raise ValueError("interval must be positive")
        if eco_interval < normal_interval:
            raise ValueError("eco_interval must be >= normal_interval")
        if idle_timeout < 0 or recovery_budget < 0:
            raise ValueError("timeout/budget must be non-negative")
        self.idle_timeout = idle_timeout
        self.normal_interval = normal_interval
        self.eco_interval = eco_interval
        self.recovery_budget = recovery_budget
        self._clock = clock

        self._lock = threading.RLock()
        self._activity = threading.Event()
        now = self._clock()
        self._last_activity = now
        self._mode = Mode.NORMAL
        self._recovery_deadline: float | None = None
        self._last_recovery_elapsed: float | None = None
        self._eco_entries = 0
        self._wakeups = 0

    @property
    def mode(self) -> Mode:
        with self._lock:
            return self._mode

    @property
    def current_interval(self) -> float:
        return self.eco_interval if self.mode is Mode.ECO else self.normal_interval

    @property
    def activity_event(self) -> threading.Event:
        return self._activity

    def record_activity(self) -> None:
        """请求到达时调用：刷新活动时间，必要时立即唤醒并切回常规模式。"""
        with self._lock:
            now = self._clock()
            was_eco = self._mode is Mode.ECO
            self._last_activity = now
            if was_eco:
                self._mode = Mode.NORMAL
                self._recovery_deadline = now + self.recovery_budget
        self._activity.set()

    def poll(self, now: float | None = None) -> Mode:
        """每次后台唤醒时调用，按空闲时长推进模式状态。"""
        with self._lock:
            now = self._clock() if now is None else now
            self._wakeups += 1
            if self._mode is Mode.NORMAL:
                idle_for = now - self._last_activity
                if idle_for >= self.idle_timeout:
                    self._mode = Mode.ECO
                    self._eco_entries += 1
            return self._mode

    def mark_recovered(self, now: float | None = None) -> float | None:
        """业务侧确认已回到常规吞吐后调用，返回本次恢复实际耗时（秒）。"""
        with self._lock:
            now = self._clock() if now is None else now
            if self._recovery_deadline is None:
                return self._last_recovery_elapsed
            elapsed = max(0.0, now - (self._recovery_deadline - self.recovery_budget))
            self._last_recovery_elapsed = elapsed
            self._recovery_deadline = None
            return elapsed

    def is_recovered(self, now: float | None = None) -> bool:
        with self._lock:
            if self._recovery_deadline is None:
                return True
            now = self._clock() if now is None else now
            return now >= self._recovery_deadline

    def recovery_remaining(self, now: float | None = None) -> float:
        with self._lock:
            if self._recovery_deadline is None:
                return 0.0
            now = self._clock() if now is None else now
            return max(0.0, self._recovery_deadline - now)

    def wait(self, timeout: float) -> bool:
        """可中断等待：有请求活动时提前返回。返回 True 表示被活动唤醒。"""
        triggered = self._activity.wait(timeout)
        if triggered:
            self._activity.clear()
        return triggered

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "mode": self._mode.value,
                "interval": self.current_interval,
                "idle_seconds": max(0.0, self._clock() - self._last_activity),
                "eco_entries": self._eco_entries,
                "wakeups": self._wakeups,
                "recovered": self.is_recovered(),
                "last_recovery_elapsed": self._last_recovery_elapsed,
            }
