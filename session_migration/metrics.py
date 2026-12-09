from __future__ import annotations

import threading
import time
from contextlib import contextmanager
from typing import Iterator


class LatencyStats:
    def __init__(self) -> None:
        self._samples_ms: list[float] = []
        self._lock = threading.Lock()

    def record_seconds(self, elapsed_s: float) -> None:
        with self._lock:
            self._samples_ms.append(max(0.0, elapsed_s * 1000.0))

    @staticmethod
    def _percentile(sorted_values: list[float], percentile: float) -> float:
        if not sorted_values:
            return 0.0
        if len(sorted_values) == 1:
            return sorted_values[0]
        position = (len(sorted_values) - 1) * percentile
        lower = int(position)
        upper = min(lower + 1, len(sorted_values) - 1)
        fraction = position - lower
        return sorted_values[lower] * (1.0 - fraction) + sorted_values[upper] * fraction

    def snapshot(self) -> dict[str, float | int]:
        with self._lock:
            values = sorted(self._samples_ms)
        if not values:
            return {
                "count": 0,
                "p50_ms": 0.0,
                "p95_ms": 0.0,
                "p99_ms": 0.0,
                "min_ms": 0.0,
                "max_ms": 0.0,
                "mean_ms": 0.0,
            }
        return {
            "count": len(values),
            "p50_ms": round(self._percentile(values, 0.50), 6),
            "p95_ms": round(self._percentile(values, 0.95), 6),
            "p99_ms": round(self._percentile(values, 0.99), 6),
            "min_ms": round(values[0], 6),
            "max_ms": round(values[-1], 6),
            "mean_ms": round(sum(values) / len(values), 6),
        }


class Metrics:
    def __init__(self, counter_names: tuple[str, ...] = ()) -> None:
        self.counters: dict[str, int] = {name: 0 for name in counter_names}
        self.latencies: dict[str, LatencyStats] = {}
        self._lock = threading.Lock()

    def increment(self, name: str, amount: int = 1) -> None:
        with self._lock:
            self.counters[name] = self.counters.get(name, 0) + amount

    def add_counter(self, name: str, amount: int) -> None:
        self.increment(name, amount)

    def latency(self, name: str) -> LatencyStats:
        with self._lock:
            if name not in self.latencies:
                self.latencies[name] = LatencyStats()
            return self.latencies[name]

    @contextmanager
    def time(self, name: str) -> Iterator[None]:
        started = time.perf_counter()
        try:
            yield
        finally:
            self.latency(name).record_seconds(time.perf_counter() - started)

    def latency_snapshot(self, name: str) -> dict[str, float | int]:
        return self.latency(name).snapshot()

    def counters_snapshot(self) -> dict[str, int]:
        with self._lock:
            return dict(self.counters)

    def latency_snapshots(self, names: tuple[str, ...]) -> dict[str, dict[str, float | int]]:
        return {name: self.latency_snapshot(name) for name in names}
