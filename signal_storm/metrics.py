"""Small allocation-conscious latency histogram used by the controller."""

from __future__ import annotations

import threading
from collections.abc import Iterable


class PercentileTracker:
    """Thread-safe exact percentile tracker for nanosecond samples."""

    def __init__(self, samples: Iterable[int] | None = None):
        self._lock = threading.Lock()
        self._samples: list[int] = list(samples or ())

    def record(self, value_ns: int) -> None:
        with self._lock:
            self._samples.append(int(value_ns))

    def add_many(self, values_ns: Iterable[int]) -> None:
        with self._lock:
            self._samples.extend(int(value) for value in values_ns)

    def count(self) -> int:
        with self._lock:
            return len(self._samples)

    def percentile_ns(self, percentile: float) -> int:
        if not 0.0 <= percentile <= 1.0:
            raise ValueError("percentile must be in [0, 1]")
        with self._lock:
            if not self._samples:
                return 0
            ordered = sorted(self._samples)
            if percentile == 0.0:
                return ordered[0]
            if percentile == 1.0:
                return ordered[-1]
            position = (len(ordered) - 1) * percentile
            lower = int(position)
            upper = min(lower + 1, len(ordered) - 1)
            fraction = position - lower
            return int(ordered[lower] + (ordered[upper] - ordered[lower]) * fraction)

    def max_ns(self) -> int:
        return self.percentile_ns(1.0)

    def snapshot_ms(self, percentiles: tuple[float, ...] = (0.50, 0.95, 0.99)) -> dict[str, float]:
        with self._lock:
            count = len(self._samples)
            if count == 0:
                return {"count": 0, **{f"p{int(p * 100):02d}_ms": 0.0 for p in percentiles}, "max_ms": 0.0}
            ordered = sorted(self._samples)

            def value(p: float) -> int:
                if p >= 1.0:
                    return ordered[-1]
                position = (len(ordered) - 1) * p
                lower = int(position)
                upper = min(lower + 1, len(ordered) - 1)
                fraction = position - lower
                return int(
                    ordered[lower]
                    + (ordered[upper] - ordered[lower]) * fraction
                )

            result: dict[str, float] = {"count": count}
            for p in percentiles:
                key = f"p{round(p * 100):02d}_ms"
                result[key] = value(p) / 1_000_000.0
            result["max_ms"] = ordered[-1] / 1_000_000.0
            return result

    def samples_ns(self) -> list[int]:
        with self._lock:
            return self._samples.copy()
