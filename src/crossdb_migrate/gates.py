"""Production gates that must all pass before the target can take traffic."""

from __future__ import annotations

import math
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from enum import Enum
from typing import Mapping

from .models import MigrationLimits, StorageEstimate


class GateStatus(str, Enum):
    PASS = "pass"
    FAIL = "fail"


@dataclass(frozen=True, slots=True)
class GateReport:
    name: str
    status: GateStatus
    message: str
    details: Mapping[str, object] = field(default_factory=dict)

    @property
    def passed(self) -> bool:
        return self.status is GateStatus.PASS


class StorageGate:
    def __init__(self, limits: MigrationLimits) -> None:
        self.limits = limits

    def evaluate(self, estimate: StorageEstimate) -> GateReport:
        limit = self.limits.max_extra_storage_ratio
        passed = estimate.ratio <= limit
        return GateReport(
            name="storage",
            status=GateStatus.PASS if passed else GateStatus.FAIL,
            message=(
                f"extra storage ratio {estimate.ratio:.2%} "
                f"{'<=' if passed else '>'} limit {limit:.2%}"
            ),
            details={
                "source_bytes": estimate.source_bytes,
                "extra_bytes": estimate.extra_bytes,
                "ratio": estimate.ratio,
                "limit": limit,
            },
        )


class ShadowGate:
    def __init__(self, limits: MigrationLimits) -> None:
        self.limits = limits

    def evaluate(
        self,
        *,
        compared: int,
        mismatches: int,
        errors: int,
        dropped: int,
    ) -> GateReport:
        zero_errors = mismatches == 0 and errors == 0 and dropped == 0
        coverage = compared >= self.limits.min_shadow_samples
        passed = zero_errors and coverage
        if mismatches:
            message = f"{mismatches} field semantic mismatch(es)"
        elif errors:
            message = f"{errors} shadow execution error(s)"
        elif dropped:
            message = f"{dropped} shadow sample(s) dropped"
        elif not coverage:
            message = (
                f"shadow coverage {compared} is below "
                f"{self.limits.min_shadow_samples}"
            )
        else:
            message = (
                f"{compared} comparisons, zero semantic mismatches, zero errors"
            )
        return GateReport(
            name="shadow_semantics",
            status=GateStatus.PASS if passed else GateStatus.FAIL,
            message=message,
            details={
                "compared": compared,
                "mismatches": mismatches,
                "errors": errors,
                "dropped": dropped,
                "min_samples": self.limits.min_shadow_samples,
            },
        )


class ReadLatencyGate:
    """Thread-safe rolling p99 measurement for normal production reads."""

    def __init__(self, limits: MigrationLimits, window_size: int = 10_000) -> None:
        if window_size < limits.min_shadow_samples:
            raise ValueError("latency window is smaller than the sample minimum")
        self.limits = limits
        self._samples: deque[float] = deque(maxlen=window_size)
        self._lock = threading.Lock()

    def observe(self, latency_ms: float) -> None:
        if not math.isfinite(latency_ms) or latency_ms < 0:
            raise ValueError("latency must be a finite non-negative value")
        with self._lock:
            self._samples.append(latency_ms)

    def timed(self) -> _ReadTimer:
        return _ReadTimer(self)

    def snapshot(self) -> tuple[float, ...]:
        with self._lock:
            return tuple(self._samples)

    def p99_ms(self) -> float | None:
        samples = self.snapshot()
        if not samples:
            return None
        ordered = sorted(samples)
        index = max(0, math.ceil(len(ordered) * 0.99) - 1)
        return ordered[index]

    def evaluate(self) -> GateReport:
        samples = self.snapshot()
        p99 = self.p99_ms()
        limit = self.limits.read_p99_limit_ms
        coverage = len(samples) >= self.limits.min_shadow_samples
        passed = p99 is not None and p99 <= limit and coverage
        if p99 is None:
            message = "no read latency samples"
        elif not coverage:
            message = f"only {len(samples)} read samples; need {self.limits.min_shadow_samples}"
        else:
            message = f"p99 {p99:.3f} ms {'<=' if passed else '>'} limit {limit} ms"
        return GateReport(
            name="read_latency",
            status=GateStatus.PASS if passed else GateStatus.FAIL,
            message=message,
            details={
                "samples": len(samples),
                "p99_ms": p99,
                "limit_ms": limit,
            },
        )


class _ReadTimer:
    __slots__ = ("_gate", "_started")

    def __init__(self, gate: ReadLatencyGate) -> None:
        self._gate = gate
        self._started = time.perf_counter()

    def __enter__(self) -> _ReadTimer:
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        elapsed_ms = (time.perf_counter() - self._started) * 1000
        self._gate.observe(elapsed_ms)
