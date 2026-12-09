from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from typing import Callable

from .governor import Governor, Mode


@dataclass
class FixedRateTask:
    """固定周期任务：无论是否处于节能模式，漏执行次数必须为零。

    节能模式只允许拉长"检查间隔"，不允许跳过任何到期周期；调度器在
    每次唤醒时按累计时间追赶所有漏掉的触发。
    """

    name: str
    interval: float
    job: Callable[[], None]
    start_time: float = 0.0
    runs: int = 0
    catch_ups: int = 0
    dropped_runs: int = 0

    @property
    def next_run(self) -> float:
        return self.start_time + (self.runs + 1) * self.interval

    def due_count(self, now: float) -> int:
        """截止 ``now`` 应当执行到的累计周期数（整数，无浮点累积误差）。"""
        if self.start_time == 0.0:
            return 0
        return max(self.runs, int((now - self.start_time) // self.interval))


@dataclass
class PatrolTask:
    """巡检任务：节能模式下间隔翻倍，即巡检频率减半。"""

    name: str
    base_interval: float
    job: Callable[[], None]
    eco_factor: float = 2.0
    next_run: float = 0.0
    runs: int = 0
    last_interval: float = 0.0

    def effective_interval(self, mode: Mode) -> float:
        return self.base_interval * (self.eco_factor if mode is Mode.ECO else 1.0)

    def schedule(self, now: float, mode: Mode) -> None:
        self.last_interval = self.effective_interval(mode)
        self.next_run = now + self.last_interval


class Scheduler:
    def __init__(
        self,
        governor: Governor,
        tasks: list[FixedRateTask | PatrolTask] | None = None,
        clock=time.monotonic,
    ) -> None:
        self.governor = governor
        self.tasks: list[FixedRateTask | PatrolTask] = list(tasks or [])
        self._clock = clock
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self.ticks = 0

    def add(self, task: FixedRateTask | PatrolTask) -> None:
        self.tasks.append(task)

    def tick(self, now: float | None = None) -> None:
        """推进一次调度循环：更新模式并触发到期任务。"""
        now = self._clock() if now is None else now
        mode = self.governor.poll(now)
        self.ticks += 1
        for task in self.tasks:
            if isinstance(task, FixedRateTask):
                if task.start_time == 0.0:
                    task.start_time = now
                    continue
                before = task.runs
                expected = task.due_count(now)
                while task.runs < expected:
                    task.job()
                    task.runs += 1
                fired = task.runs - before
                if fired > 1 and mode is Mode.ECO:
                    task.catch_ups += fired - 1
            else:
                if task.next_run == 0.0:
                    task.schedule(now, mode)
                    continue
                if now >= task.next_run:
                    task.job()
                    task.runs += 1
                    task.schedule(now, mode)

    def run_forever(self) -> None:
        while not self._stop.is_set():
            self.tick()
            interval = self.governor.current_interval
            if self.governor.wait(interval):
                self.governor.poll()

    def start(self) -> None:
        if self._thread is not None:
            return
        self._stop.clear()
        self._thread = threading.Thread(
            target=self.run_forever, name="eco-scheduler", daemon=True
        )
        self._thread.start()

    def stop(self, timeout: float = 1.0) -> None:
        self._stop.set()
        self.governor.activity_event.set()
        if self._thread is not None:
            self._thread.join(timeout)
            self._thread = None

    def missed_total(self) -> int:
        """固定周期任务被丢弃、从未执行的周期数；要求始终为 0。"""
        return sum(
            t.dropped_runs for t in self.tasks if isinstance(t, FixedRateTask)
        )

    def catch_up_total(self) -> int:
        """因唤醒间隔拉长而补齐执行的周期数（补齐即已真实执行，不算漏执行）。"""
        return sum(
            t.catch_ups for t in self.tasks if isinstance(t, FixedRateTask)
        )
