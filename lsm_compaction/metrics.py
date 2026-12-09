"""Lightweight in-process metrics for foreground latency and compaction runs."""

from __future__ import annotations

import threading
import time


class LatencyRecorder:
    def __init__(self) -> None:
        self._samples_ms: list[float] = []
        self._lock = threading.Lock()

    def time(self, fn, *args, **kwargs):
        start = time.perf_counter()
        try:
            return fn(*args, **kwargs)
        finally:
            elapsed_ms = (time.perf_counter() - start) * 1000.0
            with self._lock:
                self._samples_ms.append(elapsed_ms)

    def percentile(self, pct: float) -> float:
        with self._lock:
            if not self._samples_ms:
                return 0.0
            ordered = sorted(self._samples_ms)
            rank = min(len(ordered) - 1, int(round((pct / 100.0) * (len(ordered) - 1))))
            return ordered[rank]

    def max_ms(self) -> float:
        with self._lock:
            return max(self._samples_ms, default=0.0)

    def count(self) -> int:
        with self._lock:
            return len(self._samples_ms)

    def snapshot(self) -> dict[str, float]:
        return {
            "p50_ms": self.percentile(50),
            "p95_ms": self.percentile(95),
            "p99_ms": self.percentile(99),
            "max_ms": self.max_ms(),
            "samples": self.count(),
        }


def throughput_bps(byte_count: int, window_seconds: float) -> float:
    if window_seconds <= 0:
        return 0.0
    return byte_count / window_seconds
