from __future__ import annotations

from .config import CompactionConfig
from .errors import MemoryBudgetError


def current_rss_bytes() -> int:
    """Return this process's resident memory, with cgroup only as fallback."""
    try:
        with open("/proc/self/status", "r", encoding="ascii") as handle:
            for line in handle:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) * 1024
    except (OSError, ValueError, IndexError):
        pass
    for path in (
        "/sys/fs/cgroup/memory.current",
        "/sys/fs/cgroup/memory/memory.usage_in_bytes",
    ):
        try:
            with open(path, "r", encoding="ascii") as handle:
                return int(handle.read().strip())
        except (OSError, ValueError):
            continue
    return 0


class ResourceGovernor:
    """Monitors RSS and halves the worker ceiling if pressure appears."""

    def __init__(self, config: CompactionConfig) -> None:
        self.config = config
        self.max_workers = config.max_workers
        self.effective_workers = config.max_workers
        self.peak_rss_bytes = current_rss_bytes()
        self.degraded = False

    def sample(self) -> int:
        rss = current_rss_bytes()
        self.peak_rss_bytes = max(self.peak_rss_bytes, rss)
        soft_limit = int(
            self.config.memory_limit_bytes * self.config.memory_soft_fraction
        )
        if rss > soft_limit and not self.degraded:
            self.effective_workers = max(1, self.max_workers // 2)
            self.degraded = True
        return rss

    def check(self) -> None:
        rss = self.sample()
        if rss > self.config.memory_limit_bytes:
            raise MemoryBudgetError(
                f"resident memory {rss} exceeds limit "
                f"{self.config.memory_limit_bytes}"
            )
