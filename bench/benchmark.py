"""Throughput benchmark: baseline durable store vs failure-visibility store.

Both stores perform identical framing and fsync work; the only difference is
the fault-event bookkeeping, degraded-state gate and recovery monitor. The
benchmark reports the median RPS ratio which must stay at or above 0.9.
"""

from __future__ import annotations

import argparse
import json
import os
import statistics
import threading
import time

from failvis import BaselineStore, PersistentStore


def _payload(size: int) -> bytes:
    return b"x" * size


def _run_round(store, writes: int, workers: int, payload_size: int, tag: str) -> float:
    per_worker = writes // workers
    barrier = threading.Barrier(workers)

    def worker(worker_id: int) -> None:
        barrier.wait()
        for offset in range(per_worker):
            index = worker_id * per_worker + offset
            store.commit(f"{tag}-{worker_id}-{index}", _payload(payload_size))

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(workers)]
    started = time.monotonic()
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    elapsed = time.monotonic() - started
    return (per_worker * workers) / elapsed


def benchmark(
    writes: int = 8000,
    workers: int = 16,
    payload_size: int = 128,
    rounds: int = 5,
    warmup: int = 500,
) -> dict:
    base_dir = make_temp_dir("fv-bench-")
    baseline_dir = os.path.join(base_dir, "baseline")
    failvis_dir = os.path.join(base_dir, "failvis")
    round_results = []
    baseline_rps: list[float] = []
    failvis_rps: list[float] = []

    for round_index in range(rounds):
        with BaselineStore(os.path.join(baseline_dir, f"r{round_index}")).open() as base:
            base.commit("warmup", _payload(payload_size))
            rps = _run_round(base, writes, workers, payload_size, f"b{round_index}")
            baseline_rps.append(rps)
            round_results.append({"round": round_index, "kind": "baseline", "rps": rps})

        with PersistentStore(os.path.join(failvis_dir, f"r{round_index}")).open() as vis:
            vis.commit("warmup", _payload(payload_size))
            rps = _run_round(vis, writes, workers, payload_size, f"v{round_index}")
            failvis_rps.append(rps)
            round_results.append({"round": round_index, "kind": "failvis", "rps": rps})

    baseline_median = statistics.median(baseline_rps)
    failvis_median = statistics.median(failvis_rps)
    ratio = failvis_median / baseline_median
    return {
        "writes": writes,
        "workers": workers,
        "payload_size": payload_size,
        "rounds": rounds,
        "warmup": warmup,
        "baseline_median_rps": baseline_median,
        "failvis_median_rps": failvis_median,
        "throughput_ratio": ratio,
        "overhead_percent": (1.0 - ratio) * 100.0,
        "round_results": round_results,
        "threshold_ratio": 0.9,
        "passed": ratio >= 0.9,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--writes", type=int, default=8000)
    parser.add_argument("--workers", type=int, default=16)
    parser.add_argument("--payload-size", type=int, default=128)
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--output", type=str, default=None)
    args = parser.parse_args()
    result = benchmark(
        writes=args.writes,
        workers=args.workers,
        payload_size=args.payload_size,
        rounds=args.rounds,
    )
    text = json.dumps(result, indent=2)
    if args.output:
        with open(args.output, "w", encoding="utf-8") as handle:
            handle.write(text)
    print(text)


if __name__ == "__main__":
    main()
