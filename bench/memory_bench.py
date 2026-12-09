"""Per-read extra-memory benchmark.

``tracemalloc`` captures Python-level allocations performed by one read, i.e.
the transient work the global view adds on top of the long-lived layer/bloom
memory. The acceptance ceiling is 4 MiB per single read.
"""

from __future__ import annotations
import sys
import tracemalloc
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from bench.workload import KEY_COUNT, build_store, key_bytes
LIMIT_BYTES = 4 * 1024 * 1024


def run(directory: str) -> dict:
    store = build_store(directory)
    view = store.global_view
    view.get(key_bytes(0))  # warm caches

    peaks = []
    for index in range(1, 501):
        tracemalloc.start()
        value = view.get(key_bytes(index * 37 % KEY_COUNT))
        _current, peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        assert value is not None
        peaks.append(peak)

    # Streaming scan: peak increment while a consumer processes the whole view.
    tracemalloc.start()
    consumed = 0
    with store.snapshot() as snap:
        for _key, _value in snap.scan():
            consumed += 1
    _current, scan_peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    resident_bloom = sum(run.bloom_bytes for run in store._runs)
    report = {
        "point_read_peak_kib": max(peaks) / 1024,
        "point_read_avg_kib": (sum(peaks) / len(peaks)) / 1024,
        "streaming_scan_peak_kib": scan_peak / 1024,
        "bloom_resident_kib": resident_bloom / 1024,
        "rows_scanned": consumed,
        "within_4mib": max(peaks) < LIMIT_BYTES,
    }
    store.close()
    return report


if __name__ == "__main__":
    result = run(str(Path(__file__).resolve().parents[1] / "bench-data" / "memory"))
    for name, value in result.items():
        if isinstance(value, float):
            print(f"{name}: {value:.2f}")
        else:
            print(f"{name}: {value}")
