"""Robust paired timing statistics for throughput measurement."""

from __future__ import annotations

import statistics
import time


def paired_overhead(
    baseline_fn,
    strict_fn,
    inner_repeats: int = 60,
    outer_runs: int = 11,
) -> tuple[float, float, float, float]:
    """Interleave baseline and strict calls and report paired ratios.

    Each strict measurement immediately follows a baseline measurement, so
    both experience the same instantaneous system load. Per-call pair ratios
    are summarized by their median, which is robust to individual scheduler
    stalls. Returns
    ``(best_overhead, median_baseline_ms, median_strict_ms, median_overhead)``.
    """
    baseline_fn()
    strict_fn()

    baseline_runs: list[float] = []
    strict_runs: list[float] = []
    ratio_runs: list[float] = []

    for _ in range(outer_runs):
        base_times: list[float] = []
        strict_times: list[float] = []
        pair_ratios: list[float] = []
        for _ in range(inner_repeats):
            start = time.perf_counter()
            baseline_fn()
            base_t = time.perf_counter() - start

            start = time.perf_counter()
            strict_fn()
            strict_t = time.perf_counter() - start

            base_times.append(base_t)
            strict_times.append(strict_t)
            pair_ratios.append((strict_t - base_t) / base_t)

        baseline_runs.append(statistics.median(base_times) * 1000.0)
        strict_runs.append(statistics.median(strict_times) * 1000.0)
        ratio_runs.append(statistics.median(pair_ratios))

    best_base = min(baseline_runs)
    best_strict = min(strict_runs)
    best_overhead = (best_strict - best_base) / best_base

    return (
        best_overhead,
        statistics.median(baseline_runs),
        statistics.median(strict_runs),
        statistics.median(ratio_runs),
    )
