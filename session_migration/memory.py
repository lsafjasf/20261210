from __future__ import annotations

import threading
from pathlib import Path

from .models import MEMORY_LIMIT_BYTES


def read_rss_bytes() -> int:
    try:
        for line in Path("/proc/self/status").read_text(encoding="utf-8").splitlines():
            if line.startswith("VmRSS:"):
                parts = line.split()
                return int(parts[1]) * 1024
    except (OSError, ValueError, IndexError):
        pass
    try:
        import resource

        return int(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss) * 1024
    except Exception:
        return 0


class MemoryMeter:
    """Conservative logical accounting for migrated state and retention ledgers."""

    def __init__(self, limit_bytes: int = MEMORY_LIMIT_BYTES) -> None:
        self.limit_bytes = limit_bytes
        self.charged_bytes = 0
        self.peak_charged_bytes = 0
        self._reservations: dict[str, int] = {}
        self._lock = threading.Lock()

    def charge(self, key: str, bytes_value: int) -> None:
        with self._lock:
            self._reservations[key] = self._reservations.get(key, 0) + max(0, bytes_value)
            self.charged_bytes = sum(self._reservations.values())
            self.peak_charged_bytes = max(self.peak_charged_bytes, self.charged_bytes)

    def release(self, key: str) -> None:
        with self._lock:
            self._reservations.pop(key, None)
            self.charged_bytes = sum(self._reservations.values())

    def snapshot(self) -> dict[str, int]:
        with self._lock:
            return {
                "limit_bytes": self.limit_bytes,
                "charged_bytes": self.charged_bytes,
                "peak_charged_bytes": self.peak_charged_bytes,
            }

    def within_limit(self) -> bool:
        return self.peak_charged_bytes <= self.limit_bytes
