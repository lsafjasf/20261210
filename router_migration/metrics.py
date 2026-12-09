"""线程安全的迁移度量与 SLA 判定。"""

from __future__ import annotations

import bisect
import threading
from dataclasses import dataclass


@dataclass(frozen=True)
class SlaReport:
    """一次迁移的 SLA 核验结果。"""

    total: int
    errors: int
    misroutes: int
    duplicates: int
    queued: int
    convergence_ms: float | None
    normal_p99_ms: float | None
    queued_p99_ms: float | None
    p99_limit_ms: float
    convergence_limit_s: float

    @property
    def healthy(self) -> bool:
        """零错误路由、零重复、收敛与 p99 均达标才算健康。"""
        converged = (
            self.convergence_ms is None
            or self.convergence_ms <= self.convergence_limit_s * 1000.0
        )
        p99_ok = (
            self.normal_p99_ms is None
            or self.normal_p99_ms <= self.p99_limit_ms
        )
        return (
            self.errors == 0
            and self.misroutes == 0
            and self.duplicates == 0
            and converged
            and p99_ok
        )


class MetricsRegistry:
    """收集请求计数、延迟样本并生成 SLA 报告。"""

    def __init__(self, p99_limit_ms: float, convergence_limit_s: float) -> None:
        self._lock = threading.Lock()
        self._total = 0
        self._errors = 0
        self._misroutes = 0
        self._duplicates = 0
        self._queued = 0
        self._normal_latencies: list[float] = []
        self._queued_latencies: list[float] = []
        self._convergence_ms: float | None = None
        self._p99_limit_ms = p99_limit_ms
        self._convergence_limit_s = convergence_limit_s

    def record(
        self,
        *,
        latency_ms: float,
        queued: bool,
        is_error: bool = False,
        is_misroute: bool = False,
        is_duplicate: bool = False,
    ) -> None:
        with self._lock:
            self._total += 1
            if is_error:
                self._errors += 1
            if is_misroute:
                self._misroutes += 1
            if is_duplicate:
                self._duplicates += 1
            if queued:
                self._queued += 1
                bisect.insort(self._queued_latencies, latency_ms)
            else:
                bisect.insort(self._normal_latencies, latency_ms)

    def mark_convergence(self, elapsed_ms: float) -> None:
        with self._lock:
            self._convergence_ms = elapsed_ms

    @staticmethod
    def _percentile(sorted_samples: list[float], percentile: float) -> float | None:
        if not sorted_samples:
            return None
        if not 0.0 < percentile <= 100.0:
            raise ValueError("percentile 必须在 (0, 100] 区间")
        rank = (percentile / 100.0) * len(sorted_samples)
        index = min(len(sorted_samples) - 1, int(rank) if rank == int(rank) else int(rank))
        return sorted_samples[index]

    def snapshot(self) -> SlaReport:
        with self._lock:
            return SlaReport(
                total=self._total,
                errors=self._errors,
                misroutes=self._misroutes,
                duplicates=self._duplicates,
                queued=self._queued,
                convergence_ms=self._convergence_ms,
                normal_p99_ms=self._percentile(self._normal_latencies, 99.0),
                queued_p99_ms=self._percentile(self._queued_latencies, 99.0),
                p99_limit_ms=self._p99_limit_ms,
                convergence_limit_s=self._convergence_limit_s,
            )

    @property
    def counters(self) -> dict[str, int]:
        with self._lock:
            return {
                "total": self._total,
                "errors": self._errors,
                "misroutes": self._misroutes,
                "duplicates": self._duplicates,
                "queued": self._queued,
            }
