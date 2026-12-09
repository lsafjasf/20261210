from __future__ import annotations

import os
from collections import Counter


class FaultInjector:
    """Deterministic hard-exit points used by crash-recovery tests."""

    def __init__(self, points: tuple[str, ...], after: int) -> None:
        self.enabled = bool(points)
        self.points = set(points)
        self.after = after
        self.seen = Counter()

    @classmethod
    def from_env(cls) -> "FaultInjector":
        raw = os.environ.get("COMPACT_CRASH_AT", "")
        points = tuple(part for part in raw.split(",") if part)
        after = int(os.environ.get("COMPACT_CRASH_AFTER", "1"))
        return cls(points, after)

    def hit(self, point: str) -> None:
        if point not in self.points:
            return
        self.seen[point] += 1
        if self.seen[point] >= self.after:
            os._exit(197)
