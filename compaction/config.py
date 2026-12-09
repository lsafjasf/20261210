from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Any


def _default_workers() -> int:
    return max(1, (os.cpu_count() or 2) // 2)


@dataclass(slots=True)
class CompactionConfig:
    """Resource and durability limits for one compaction run."""

    part_target_bytes: int = 8 * 1024 * 1024
    max_workers: int = field(default_factory=_default_workers)
    memory_limit_bytes: int = 512 * 1024 * 1024
    memory_soft_fraction: float = 0.75
    recovery_budget_seconds: float = 600.0
    drop_tombstones: bool = True
    verify_parts: bool = True
    crash_at: tuple[str, ...] = ()
    crash_after: int = 1
    max_commit_attempts: int = 3

    def __post_init__(self) -> None:
        if self.part_target_bytes < 64 * 1024:
            raise ValueError("part_target_bytes must be at least 64 KiB")
        if self.memory_limit_bytes < 64 * 1024 * 1024:
            raise ValueError("memory_limit_bytes must be at least 64 MiB")
        if not 0.5 <= self.memory_soft_fraction <= 0.95:
            raise ValueError("memory_soft_fraction must be between 0.5 and 0.95")
        cpu_limit = max(1, (os.cpu_count() or 1) // 2)
        self.max_workers = max(1, min(int(self.max_workers), cpu_limit))
        if self.recovery_budget_seconds <= 0:
            raise ValueError("recovery_budget_seconds must be positive")
        if self.crash_after < 1:
            raise ValueError("crash_after must be positive")


@dataclass(slots=True)
class CompactionResult:
    op_id: str
    generation: int
    committed: bool
    resumed: bool
    already_compacted: bool
    parts: int
    records_in: int
    records_out: int
    tombstones_dropped: int
    duplicates_collapsed: int
    bytes_out: int
    effective_workers: int
    peak_rss_bytes: int
    elapsed_seconds: float

    def to_obj(self) -> dict[str, Any]:
        return {
            "op_id": self.op_id,
            "generation": self.generation,
            "committed": self.committed,
            "resumed": self.resumed,
            "already_compacted": self.already_compacted,
            "parts": self.parts,
            "records_in": self.records_in,
            "records_out": self.records_out,
            "tombstones_dropped": self.tombstones_dropped,
            "duplicates_collapsed": self.duplicates_collapsed,
            "bytes_out": self.bytes_out,
            "effective_workers": self.effective_workers,
            "peak_rss_bytes": self.peak_rss_bytes,
            "elapsed_seconds": round(self.elapsed_seconds, 6),
        }
