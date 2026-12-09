"""SLO configuration for the CPU budget controller."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class SloConfig:
    """Business-level service level objectives.

    Attributes:
        total_cpu_cap: hard ceiling on total CPU usage (fraction of machine).
        fg_throughput_floor: min foreground throughput as fraction of baseline.
        fg_p99_limit_ms: max allowed foreground p99 latency in milliseconds.
        bg_hourly_progress_floor: min background progress per hour as a
            fraction of its baseline hourly progress.
        control_interval_s: how often the controller re-evaluates budgets.
    """

    total_cpu_cap: float = 0.85
    fg_throughput_floor: float = 0.90
    fg_p99_limit_ms: float = 200.0
    bg_hourly_progress_floor: float = 0.60
    control_interval_s: float = 1.0

    def __post_init__(self) -> None:
        if not 0.0 < self.total_cpu_cap <= 1.0:
            raise ValueError("total_cpu_cap must be in (0, 1]")
        if not 0.0 < self.fg_throughput_floor <= 1.0:
            raise ValueError("fg_throughput_floor must be in (0, 1]")
        if self.fg_p99_limit_ms <= 0:
            raise ValueError("fg_p99_limit_ms must be positive")
        if not 0.0 <= self.bg_hourly_progress_floor <= 1.0:
            raise ValueError("bg_hourly_progress_floor must be in [0, 1]")
