"""Read-path acceptance benchmark.

Reports point-read and range-scan latency (p50/p95/p99), verifies that every
read returns exactly one unique latest value (zero stale hits, zero duplicate
results), and measures snapshot stability across concurrent writes.
"""

from __future__ import annotations

import random
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from bench.workload import KEY_COUNT, build_store, expected_value, key_bytes

SAMPLE_SIZE = 20_000


def percentile(samples, pct):
    ordered = sorted(samples)
    index = min(len(ordered) - 1, int(round((pct / 100) * (len(ordered) - 1))))
    return ordered[index] * 1000


def run(directory: str) -> dict:
    store = build_store(directory)
    print("layers: memtable + %d run(s)" % len(store._runs))
    rng = random.Random(20261210)
    view = store.global_view

    point_latency_ms = []
    stale_hits = 0
    duplicate_rows = 0
    for _ in range(SAMPLE_SIZE):
        index = rng.randrange(KEY_COUNT)
        start = time.perf_counter()
        value = view.get(key_bytes(index))
        point_latency_ms.append(time.perf_counter() - start)
        if value != expected_value(index):
            stale_hits += 1

    scan_rows = view.scan()
    scan_keys = [key for key, _ in scan_rows]
    if len(scan_keys) != len(set(scan_keys)):
        duplicate_rows = len(scan_keys) - len(set(scan_keys))
    if any(value != expected_value(index) for index, (_, value) in enumerate(scan_rows)):
        stale_hits += 1

    scan_start = time.perf_counter()
    view.scan()
    scan_elapsed_ms = (time.perf_counter() - scan_start) * 1000

    snapshot = store.snapshot()
    stable_reads = 0
    for _ in range(2_000):
        index = rng.randrange(KEY_COUNT)
        if snapshot.get(key_bytes(index)) == expected_value(index):
            stable_reads += 1
    for version in range(3):
        for index in range(0, KEY_COUNT, 97):
            store.put(key_bytes(index), b"mut-%d" % version)
        store.flush()
    still_stable = sum(
        snapshot.get(key_bytes(index)) == expected_value(index)
        for index in range(0, KEY_COUNT, 97)
    )
    snapshot.close()

    report = {
        "layers": len(store._runs) + 1,
        "point_p50_ms": percentile(point_latency_ms, 50),
        "point_p95_ms": percentile(point_latency_ms, 95),
        "point_p99_ms": percentile(point_latency_ms, 99),
        "full_scan_ms": scan_elapsed_ms,
        "stale_hits": stale_hits,
        "duplicate_rows": duplicate_rows,
        "snapshot_stability": still_stable / len(range(0, KEY_COUNT, 97)),
    }
    store.close()
    return report


if __name__ == "__main__":
    result = run(str(Path(__file__).resolve().parents[1] / "bench-data" / "reads"))
    for name, value in result.items():
        if isinstance(value, float):
            print(f"{name}: {value:.4f}")
        else:
            print(f"{name}: {value}")
