"""Compaction throughput benchmark.

Baseline throughput is a sequential streaming merge that performs the same
I/O and heap work without snapshot bookkeeping, so the comparison isolates
the overhead added by the real snapshot-aware compaction path. The allowed
regression is 20% (ratio must stay >= 0.80).
"""

from __future__ import annotations

import heapq
import shutil
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from bench.workload import KEY_COUNT, VERSIONS_PER_KEY, build_store
from versionstore.compaction import compact_runs, merge_entries
from versionstore.run import RunBuilder


def baseline_merge_write(runs, output_path: str) -> int:
    """Fair baseline: same mmap reads, heap merge and block-sized writes,
    without the per-key version collapse performed by real compaction."""
    builder = RunBuilder(output_path, run_id=9_999_002)
    count = 0
    for key, seqno, value in merge_entries(run.iter_all() for run in runs):
        builder.add(key, seqno, value)
        count += 1
    run = builder.finish()
    run.close()
    return count


def run(directory: str) -> dict:
    base = Path(directory)
    store = build_store(str(base / "source"))
    runs = list(store._runs)
    total_input = sum(run.entry_count for run in runs)
    assert total_input == KEY_COUNT * VERSIONS_PER_KEY

    baseline_path = base / "baseline"
    shutil.rmtree(baseline_path, ignore_errors=True)
    baseline_path.mkdir(parents=True)
    start = time.perf_counter()
    streamed = baseline_merge_write(runs, str(baseline_path / "base.sst"))
    baseline_s = time.perf_counter() - start

    output = base / "compacted"
    shutil.rmtree(output, ignore_errors=True)
    output.mkdir(parents=True)
    start = time.perf_counter()
    new_run, discarded = compact_runs(runs, str(output / "out.sst"), run_id=9_999_001)
    compaction_s = time.perf_counter() - start

    baseline_mb_s = (streamed * 64) / baseline_s / 1024 / 1024
    compaction_mb_s = (total_input * 64) / compaction_s / 1024 / 1024
    ratio = compaction_mb_s / baseline_mb_s if baseline_mb_s else 1.0
    report = {
        "input_entries": total_input,
        "output_entries": new_run.entry_count,
        "discarded_entries": discarded,
        "baseline_merge_s": baseline_s,
        "compaction_s": compaction_s,
        "baseline_throughput_mib_s": baseline_mb_s,
        "compaction_throughput_mib_s": compaction_mb_s,
        "throughput_ratio": ratio,
        "within_20pct_budget": ratio >= 0.80,
    }
    new_run.close()
    store.close()
    return report


if __name__ == "__main__":
    result = run(str(Path(__file__).resolve().parents[1] / "bench-data" / "compaction"))
    for name, value in result.items():
        if isinstance(value, float):
            print(f"{name}: {value:.4f}")
        else:
            print(f"{name}: {value}")
