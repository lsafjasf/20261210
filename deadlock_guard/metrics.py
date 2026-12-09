"""Thread-safe metrics registry for SLO verification."""

from __future__ import annotations

import threading
from collections import Counter


class Metrics:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.submitted = 0
        self.completed = 0
        self.failed = 0
        self.cycles_broken = 0
        self.aborts_total = 0
        self.aborts_by_priority: Counter[int] = Counter()
        self.healthy_aborts = 0
        self.false_aborts = 0
        self.latencies_ms: list[float] = []

    def record_submitted(self) -> None:
        with self._lock:
            self.submitted += 1

    def record_completion(self, latency_ms: float) -> None:
        with self._lock:
            self.completed += 1
            self.latencies_ms.append(latency_ms)

    def record_failure(self) -> None:
        with self._lock:
            self.failed += 1

    def record_abort(self, priority: int, healthy: bool) -> None:
        with self._lock:
            self.aborts_total += 1
            self.aborts_by_priority[priority] += 1
            if healthy:
                self.healthy_aborts += 1

    def record_cycle_broken(self, victim: str, cycle: tuple[str, ...]) -> None:
        with self._lock:
            self.cycles_broken += 1

    def percentile(self, p: float) -> float:
        with self._lock:
            data = sorted(self.latencies_ms)
        if not data:
            return 0.0
        idx = min(len(data) - 1, int(len(data) * p / 100.0 + 0.999999) - 1)
        return data[max(0, idx)]

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "submitted": self.submitted,
                "completed": self.completed,
                "failed": self.failed,
                "cycles_broken": self.cycles_broken,
                "aborts_total": self.aborts_total,
                "aborts_by_priority": dict(self.aborts_by_priority),
                "healthy_aborts": self.healthy_aborts,
                "false_aborts": self.false_aborts,
            }
