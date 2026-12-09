"""SLO benchmark for dictionary-reference isolation mode.

Validates the acceptance envelope on a deterministic shared-dictionary
workload:

* faulty columns emit dtype zeros, healthy columns read at 100%
* query latency p99 <= 150 ms
* isolation metadata overhead <= 10% versus default references
* cache hit-rate degradation <= 5 percentage points
* resident peak memory <= 512 MB

Run::

    python3 -m benchmarks.slo_benchmark

Exit code is non-zero if any SLO is violated.
"""

from __future__ import annotations

import gc
import random
import resource
import sys
import time
import tracemalloc
from dataclasses import dataclass
from typing import Dict, List, Sequence, Tuple

from columnar import DType, IsolationMode
from columnar.builder import build_table

P99_LIMIT_MS = 150.0
METADATA_OVERHEAD_LIMIT = 0.10
HIT_RATE_DELTA_LIMIT = 0.05
MEMORY_LIMIT_MB = 512.0

NUM_ROW_GROUPS = 8
ROWS_PER_GROUP = 2_000
MEMORY_ROWS_PER_GROUP = 100_000
NUM_QUERIES = 200
SEED = 20261210

COLUMNS = [
    (0, "country", DType.STRING, "geo"),
    (1, "region", DType.STRING, "geo"),
    (2, "city", DType.STRING, "geo"),
    (3, "tier", DType.INT32, "lvl"),
    (4, "score_band", DType.INT32, "lvl"),
]

PROJECTIONS = [
    ["country", "region", "city", "tier", "score_band"],
    ["country", "tier"],
    ["region", "city"],
    ["score_band"],
]


@dataclass
class BenchReport:
    label: str
    p99_ms: float
    healthy_read_rate: float
    faulty_zero_rate: float
    cache_hit_rate: float
    metadata_bytes: int
    peak_memory_mb: float


def make_dataset(rows_per_group: int = ROWS_PER_GROUP) -> Tuple[Dict, List[Dict[int, List[int]]]]:
    rng = random.Random(SEED)
    dictionaries = {
        "geo": (DType.STRING, tuple(f"geo_{i}" for i in range(256))),
        "lvl": (DType.INT32, tuple(range(64))),
    }
    groups = []
    for _ in range(NUM_ROW_GROUPS):
        groups.append(
            {
                0: [rng.randrange(256) for _ in range(rows_per_group)],
                1: [rng.randrange(256) for _ in range(rows_per_group)],
                2: [rng.randrange(256) for _ in range(rows_per_group)],
                3: [rng.randrange(64) for _ in range(rows_per_group)],
                4: [rng.randrange(64) for _ in range(rows_per_group)],
            }
        )
    return dictionaries, groups


def percentile(samples: Sequence[float], pct: float) -> float:
    if not samples:
        return 0.0
    ordered = sorted(samples)
    rank = min(len(ordered) - 1, int(round((pct / 100.0) * (len(ordered) - 1))))
    return ordered[rank]


def table_metadata_bytes(table) -> int:
    total = 0
    for group in table._blocks.values():
        for block in group.values():
            total += block.descriptor_bytes()
    return total


def build_workload(mode: IsolationMode, dictionaries, groups, faulty: bool):
    table, registry = build_table("events", mode, COLUMNS, dictionaries, groups)
    if faulty:
        # Two fully faulty string blocks and four cell-level int faults.
        table._blocks[1][2].mark_faulty("torn footer")
        table._blocks[5][0].mark_faulty("checksum mismatch")
        rng = random.Random(SEED + 1)
        for row_group_id in (2, 3, 6, 7):
            row = rng.randrange(len(next(iter(table._blocks[row_group_id].values()))._indices))
            table._blocks[row_group_id][3].corrupt_cell(row, sentinel=10_000)
    return table, registry


def run_workload(table, registry) -> Tuple[List[float], dict]:
    rng = random.Random(SEED + 2)
    latencies: List[float] = []

    for _ in range(NUM_QUERIES):
        projection = PROJECTIONS[rng.randrange(len(PROJECTIONS))]
        start = time.perf_counter()
        result = table.query(projection)
        latencies.append((time.perf_counter() - start) * 1000.0)

    healthy_rate = _overall_healthy_rate(table)
    return latencies, {
        "healthy_read_rate": healthy_rate,
        "cache_hit_rate": registry.cache.stats.hit_rate,
    }


def _overall_healthy_rate(table) -> float:
    # One full projection pass gives the definitive healthy-column read rate.
    projection = [column[1] for column in COLUMNS]
    result = table.query(projection)
    denominator = table.healthy_cell_count(projection)
    return result.stats.healthy_read_rate(denominator)


def measure(label: str, mode: IsolationMode, faulty: bool) -> BenchReport:
    dictionaries, groups = make_dataset()
    gc.collect()
    tracemalloc.start()
    try:
        table, registry = build_workload(mode, dictionaries, groups, faulty)
        latencies, info = run_workload(table, registry)
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()

    memory_mb = measure_memory_peak()

    return BenchReport(
        label=label,
        p99_ms=percentile(latencies, 99.0),
        healthy_read_rate=info["healthy_read_rate"],
        faulty_zero_rate=_faulty_zero_rate(table),
        cache_hit_rate=info["cache_hit_rate"],
        metadata_bytes=table_metadata_bytes(table),
        peak_memory_mb=max(peak / (1024.0 * 1024.0), memory_mb),
    )


def measure_memory_peak() -> float:
    """Peak resident traced memory while building the large-scale table.

    Kept separate from the latency workload so p99 measurement stays fast while
    the memory ceiling is still proven on a multi-million-cell dataset.
    """
    dictionaries, groups = make_dataset(rows_per_group=MEMORY_ROWS_PER_GROUP)
    gc.collect()
    tracemalloc.start()
    try:
        table, _registry = build_workload(
            IsolationMode.DICT_REF_ISOLATION, dictionaries, groups, faulty=True
        )
        projection = [column[1] for column in COLUMNS]
        table.query(projection)
        _, traced_peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    # ru_maxrss is reported in kilobytes on Linux and covers the whole process
    # (interpreter included), so it is the more conservative envelope.
    rss_peak_kb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    rss_peak_mb = rss_peak_kb / 1024.0
    traced_peak_mb = traced_peak / (1024.0 * 1024.0)
    return max(rss_peak_mb, traced_peak_mb)


def _faulty_zero_rate(table) -> float:
    """Share of fault-affected cells that materialized as dtype zeros.

    Only fully faulty blocks plus individually corrupt cells are expected to
    emit zeros; sibling healthy cells inside a partially corrupt block must
    still decode normally.
    """
    projection = [column[1] for column in COLUMNS]
    result = table.query(projection)
    affected_cells = 0
    for group in table._blocks.values():
        for column_name in projection:
            block = group[table._columns[column_name]]
            if block.faulty:
                affected_cells += block.num_rows
            else:
                affected_cells += len(block.corrupt_cells)
    if affected_cells == 0:
        return 1.0
    return min(1.0, result.stats.cells_zeroed / affected_cells)


def main() -> int:
    reports = {
        "default_healthy": measure("default / healthy", IsolationMode.DEFAULT, False),
        "isolation_healthy": measure(
            "isolation / healthy", IsolationMode.DICT_REF_ISOLATION, False
        ),
        "isolation_faulty": measure(
            "isolation / faulty", IsolationMode.DICT_REF_ISOLATION, True
        ),
    }

    _print_reports(reports)
    return _evaluate(reports)


def _print_reports(reports: Dict[str, BenchReport]) -> None:
    header = (
        f"{'workload':<22}{'p99(ms)':>10}{'healthy%':>10}"
        f"{'zero%':>8}{'cache%':>9}{'meta(B)':>10}{'mem(MB)':>10}"
    )
    print(header)
    print("-" * len(header))
    for report in reports.values():
        print(
            f"{report.label:<22}{report.p99_ms:>10.2f}"
            f"{report.healthy_read_rate * 100:>9.2f}%"
            f"{report.faulty_zero_rate * 100:>7.2f}%"
            f"{report.cache_hit_rate * 100:>8.2f}%"
            f"{report.metadata_bytes:>10}{report.peak_memory_mb:>10.1f}"
        )


def _evaluate(reports: Dict[str, BenchReport]) -> int:
    failures: List[str] = []
    faulty = reports["isolation_faulty"]
    default = reports["default_healthy"]
    isolation = reports["isolation_healthy"]

    if faulty.healthy_read_rate < 1.0:
        failures.append(
            f"healthy read rate {faulty.healthy_read_rate:.4f} < 1.00"
        )
    if faulty.faulty_zero_rate < 1.0:
        failures.append(
            f"faulty zero rate {faulty.faulty_zero_rate:.4f} < 1.00"
        )
    for report in reports.values():
        if report.p99_ms > P99_LIMIT_MS:
            failures.append(
                f"{report.label} p99 {report.p99_ms:.2f}ms > {P99_LIMIT_MS}ms"
            )
        if report.peak_memory_mb > MEMORY_LIMIT_MB:
            failures.append(
                f"{report.label} peak {report.peak_memory_mb:.1f}MB > {MEMORY_LIMIT_MB}MB"
            )

    overhead = (
        isolation.metadata_bytes - default.metadata_bytes
    ) / default.metadata_bytes
    if overhead > METADATA_OVERHEAD_LIMIT:
        failures.append(
            f"metadata overhead {overhead:.4f} > {METADATA_OVERHEAD_LIMIT}"
        )

    hit_delta = default.cache_hit_rate - isolation.cache_hit_rate
    if hit_delta > HIT_RATE_DELTA_LIMIT:
        failures.append(
            f"cache hit-rate drop {hit_delta:.4f} > {HIT_RATE_DELTA_LIMIT}"
        )

    print()
    print(f"metadata overhead: {overhead * 100:.2f}% (limit 10.00%)")
    print(
        "cache hit-rate delta: "
        f"{hit_delta * 100:+.2f} pp (allowed drop 5.00 pp)"
    )
    if failures:
        print("\nSLO VIOLATIONS:")
        for failure in failures:
            print(f"  - {failure}")
        return 1
    print("\nAll SLOs satisfied.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
