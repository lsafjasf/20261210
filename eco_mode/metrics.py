from __future__ import annotations

import os
import threading
import time


class LatencyTracker:
    """线程安全的请求延迟记录与分位数统计。"""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._samples: list[float] = []

    def record(self, seconds: float) -> None:
        with self._lock:
            self._samples.append(max(0.0, seconds))

    def percentile(self, pct: float) -> float:
        """最近邻秩法分位数，pct 取 0~100。"""
        if not 0 <= pct <= 100:
            raise ValueError("pct must be in [0, 100]")
        with self._lock:
            if not self._samples:
                return 0.0
            ordered = sorted(self._samples)
        rank = int(round((pct / 100.0) * (len(ordered) - 1)))
        return ordered[rank]

    @property
    def p99(self) -> float:
        return self.percentile(99)

    @property
    def count(self) -> int:
        with self._lock:
            return len(self._samples)

    def reset(self) -> None:
        with self._lock:
            self._samples.clear()


class CpuSampler:
    """基于 /proc/stat 的 CPU 使用率采样，按逻辑核数归一化到 0~100%。"""

    def __init__(self, clock=time.monotonic) -> None:
        self._clock = clock
        self._cpu_count = os.cpu_count() or 1
        self._prev_busy = 0
        self._prev_total = 0
        self._prev_time = 0.0

    @staticmethod
    def _read_totals() -> tuple[int, int]:
        with open("/proc/stat", "r", encoding="ascii") as handle:
            fields = handle.readline().split()[1:]
        values = [int(x) for x in fields]
        idle = values[3] + (values[4] if len(values) > 4 else 0)
        total = sum(values)
        busy = total - idle
        return busy, total

    def sample(self) -> float:
        busy, total = self._read_totals()
        now = self._clock()
        if self._prev_total:
            dbusy = busy - self._prev_busy
            dtotal = total - self._prev_total
            raw = (dbusy / dtotal) if dtotal > 0 else 0.0
            percent = raw * 100.0 / self._cpu_count
        else:
            percent = 0.0
        self._prev_busy, self._prev_total, self._prev_time = busy, total, now
        return max(0.0, min(100.0, percent))

    def average(self, duration: float, interval: float = 0.05) -> float:
        """在 ``duration`` 内多次采样，返回平均 CPU 百分比。"""
        deadline = self._clock() + duration
        total = 0.0
        count = 0
        self.sample()
        while self._clock() < deadline:
            time.sleep(interval)
            total += self.sample()
            count += 1
        return total / count if count else 0.0
