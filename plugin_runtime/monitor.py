"""Sliding-window error-rate monitor for gray generations."""

from __future__ import annotations

import threading
import time
from collections import deque
from typing import Callable, Deque, Dict, Optional, Tuple


class ErrorRateMonitor:
    """Tracks per-generation error rate over a sliding time window.

    When a generation's error rate reaches ``threshold`` (default 0.1%)
    with at least ``min_samples`` observations in the window, the
    ``on_breach`` callback fires exactly once per breach episode.
    """

    def __init__(
        self,
        window_seconds: float = 10.0,
        threshold: float = 0.001,
        min_samples: int = 100,
        on_breach: Optional[Callable[[str, float], None]] = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._window = window_seconds
        self._threshold = threshold
        self._min_samples = min_samples
        self._on_breach = on_breach
        self._clock = clock
        self._lock = threading.Lock()
        self._events: Dict[str, Deque[Tuple[float, bool]]] = {}
        self._breached: Dict[str, bool] = {}
        self._totals: Dict[str, int] = {}
        self._errors: Dict[str, int] = {}

    def record(self, generation: str, ok: bool) -> None:
        now = self._clock()
        with self._lock:
            events = self._events.setdefault(generation, deque())
            events.append((now, ok))
            self._totals[generation] = self._totals.get(generation, 0) + 1
            if not ok:
                self._errors[generation] = self._errors.get(generation, 0) + 1
            self._evict(generation, now)
            rate, total = self._stats_locked(generation)
            already = self._breached.get(generation, False)
            breach = (
                not already
                and total >= self._min_samples
                and rate >= self._threshold
            )
            if breach:
                self._breached[generation] = True
            callback = self._on_breach if breach else None
        if callback is not None:
            callback(generation, rate)

    def error_rate(self, generation: str) -> float:
        with self._lock:
            self._evict(generation, self._clock())
            rate, _ = self._stats_locked(generation)
            return rate

    def sample_count(self, generation: str) -> int:
        with self._lock:
            self._evict(generation, self._clock())
            _, total = self._stats_locked(generation)
            return total

    def reset(self, generation: str) -> None:
        with self._lock:
            self._events.pop(generation, None)
            self._breached[generation] = False
            self._totals.pop(generation, None)
            self._errors.pop(generation, None)

    def _evict(self, generation: str, now: float) -> None:
        events = self._events.get(generation)
        if not events:
            return
        cutoff = now - self._window
        while events and events[0][0] < cutoff:
            _, ok = events.popleft()
            self._totals[generation] -= 1
            if not ok:
                self._errors[generation] -= 1

    def _stats_locked(self, generation: str) -> Tuple[float, int]:
        total = self._totals.get(generation, 0)
        if total == 0:
            return 0.0, 0
        errors = self._errors.get(generation, 0)
        return errors / total, total
