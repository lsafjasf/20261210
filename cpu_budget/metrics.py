"""Lightweight runtime metrics: sliding-window percentiles and EWMA."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field


@dataclass
class LatencyWindow:
    """Sliding window of latency samples (ms) with percentile queries."""

    max_samples: int = 2048
    samples: deque = field(init=False, repr=False)

    def __post_init__(self) -> None:
        self.samples = deque(maxlen=self.max_samples)

    def add(self, value_ms: float) -> None:
        self.samples.append(value_ms)

    def percentile(self, q: float) -> float:
        """Return the q-th percentile (0-100) of current samples."""
        if not self.samples:
            return 0.0
        ordered = sorted(self.samples)
        rank = (q / 100.0) * (len(ordered) - 1)
        low = int(rank)
        high = min(low + 1, len(ordered) - 1)
        frac = rank - low
        return ordered[low] * (1.0 - frac) + ordered[high] * frac

    @property
    def p99(self) -> float:
        return self.percentile(99.0)

    def __len__(self) -> int:
        return len(self.samples)


@dataclass
class Ewma:
    """Exponentially weighted moving average for throughput signals."""

    alpha: float = 0.3
    value: float = 0.0
    initialized: bool = False

    def update(self, sample: float) -> float:
        if not self.initialized:
            self.value = sample
            self.initialized = True
        else:
            self.value = self.alpha * sample + (1.0 - self.alpha) * self.value
        return self.value
