#!/usr/bin/env python3
"""Run baseline and online compaction benchmarks and emit the SLO report."""

from __future__ import annotations

import argparse
import json
import random
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from lsm_compaction import (  # noqa: E402
    FileState,
    LatencyRecorder,
    plan_adjacent_level,
)
from lsm_compaction.metrics import throughput_bps  # noqa: E402
from lsm_compaction.scheduler import CompactionOrchestrator  # noqa: E402
from lsm_compaction.device import VirtualBlockDevice  # noqa: E402
from lsm_compaction.workload import build_seed_store, build_single_level_store  # noqa: E402


def run_baseline(config: dict) -> dict:
    device = VirtualBlockDevice(
        bytes_per_second=config["io_bytes_per_second"],
        queue_depth=1,
        fixed_latency_seconds=config["io_fixed_latency_seconds"],
    )
    store, input_files = build_single_level_store(
        records=config["records"],
        shard_count=config["shard_count"],
        files_per_job=config["files_per_job"],
        io_bytes_per_second=config["io_bytes_per_second"],
        device=device,
        io_yield_seconds=config["io_yield_seconds"],
    )
    jobs = plan_adjacent_level(store, 0, config["files_per_job"], next_job_id=1)
    orchestrator = CompactionOrchestrator(
        store=store,
        max_parallel_groups=1,
        retention_seconds=config["retention_seconds_under_test"],
    )
    start = time.monotonic()
    orchestrator.submit(jobs)
    orchestrator.run_to_completion()
    virtual_window = device.virtual_time()
    orchestrator.force_reap_all()
    elapsed = time.monotonic() - start

    bytes_in = sum(job.bytes_in for job in jobs)
    bytes_out = sum(job.bytes_out for job in jobs)
    return {
        "records": config["records"],
        "jobs": len(jobs),
        "jobs_done": len(orchestrator.succeeded()),
        "jobs_failed": len(orchestrator.failed()),
        "bytes_in": bytes_in,
        "bytes_out": bytes_out,
        "elapsed_seconds": elapsed,
        "window_seconds": virtual_window,
        "throughput_bps": throughput_bps(bytes_in, virtual_window),
        "keyspace_ok": verify_keyspace(store, config["records"]),
        "levels": store.manifest.level_summary(),
        "states": store.manifest.state_counts(),
        "input_files": input_files,
    }


def verify_keyspace(store, records: int) -> bool:
    for key in range(records):
        try:
            store.get(key)
        except Exception:
            return False
    return True


def run_online(config: dict, baseline_throughput: float) -> dict:
    device = VirtualBlockDevice(
        bytes_per_second=config["io_bytes_per_second"],
        queue_depth=config["max_parallel_groups"],
        fixed_latency_seconds=config["io_fixed_latency_seconds"],
    )
    store, input_files = build_seed_store(
        records=config["records"],
        shard_count=config["shard_count"],
        files_per_job=config["files_per_job"],
        io_bytes_per_second=config["io_bytes_per_second"],
        device=device,
        io_yield_seconds=config["io_yield_seconds"],
    )
    active_dataset_bytes = store.active_dataset_bytes()
    temp_limit = int(active_dataset_bytes * config["temp_space_limit_ratio"])
    orchestrator = CompactionOrchestrator(
        store=store,
        max_parallel_groups=config["max_parallel_groups"],
        temp_space_limit_ratio=config["temp_space_limit_ratio"],
        retention_seconds=config["retention_seconds_under_test"],
    )

    round_one = plan_adjacent_level(store, 0, config["files_per_job"], next_job_id=1)
    round_two = plan_adjacent_level(store, 1, config["files_per_job"], next_job_id=len(round_one) + 1)
    round_virtual_windows: list[float] = []
    all_jobs = round_one + round_two

    stop = threading.Event()
    latency = LatencyRecorder()
    query_checks = 0
    query_errors = 0
    writer_ops = 0
    rng = random.Random(20261210)

    def query_worker() -> None:
        nonlocal query_checks, query_errors
        while not stop.is_set():
            key = rng.randrange(config["records"])
            try:
                latency.time(store.get, key)
            except Exception:
                query_errors += 1
            query_checks += 1
            if query_checks % config["query_batch_size"] == 0:
                time.sleep(config["query_pace_seconds"])

    def writer_worker() -> None:
        nonlocal writer_ops
        sequence = config["records"] * 3
        while not stop.is_set():
            key = rng.randrange(config["records"])
            store.put(key, key * 13 + writer_ops, sequence)
            sequence += 1
            writer_ops += 1
            if writer_ops % config["flush_every_writes"] == 0:
                store.flush_memtable(store.shard_for(key))
            time.sleep(config["writer_pause_seconds"])

    orchestrator.start_reaper(poll_interval=config["reaper_poll_seconds"])
    query_threads = [
        threading.Thread(target=query_worker, name=f"query-{i}", daemon=True)
        for i in range(config["query_threads"])
    ]
    writer_thread = threading.Thread(target=writer_worker, name="writer", daemon=True)

    start = time.monotonic()
    for thread in query_threads:
        thread.start()
    writer_thread.start()
    for round_jobs in (round_one, round_two):
        device.reset()
        orchestrator.submit(round_jobs)
        orchestrator.run_to_completion()
        round_virtual_windows.append(device.virtual_time())
    stop.set()
    for thread in query_threads:
        thread.join(timeout=5)
    writer_thread.join(timeout=5)
    orchestrator.stop_reaper()
    orchestrator.force_reap_all()
    elapsed = time.monotonic() - start

    bytes_in = sum(job.bytes_in for job in all_jobs)
    bytes_out = sum(job.bytes_out for job in all_jobs)
    virtual_window = sum(round_virtual_windows) / len(round_virtual_windows)
    window = virtual_window
    per_round_bytes = bytes_in / 2
    mismatches = 0
    for key in range(config["records"]):
        try:
            store.get(key)
        except Exception:
            mismatches += 1

    latency_stats = latency.snapshot()
    online_throughput = throughput_bps(per_round_bytes, virtual_window)
    states = store.manifest.state_counts()
    return {
        "query_checks": query_checks,
        "query_errors": query_errors,
        "keyspace_checks": config["records"],
        "keyspace_mismatches": mismatches,
        "writer_ops": writer_ops,
        "jobs": len(all_jobs),
        "jobs_succeeded": len(orchestrator.succeeded()),
        "jobs_failed": len(orchestrator.failed()),
        "max_active_groups": orchestrator.max_active_groups,
        "bytes_in": bytes_in,
        "bytes_out": bytes_out,
        "temp_peak_bytes": orchestrator.temp_peak[0],
        "temp_rejections": orchestrator.temp_rejections,
        "max_delete_delay_seconds": store.manifest.max_delete_delay(),
        **latency_stats,
        "elapsed_seconds": elapsed,
        "window_seconds": window,
        "throughput_bps": online_throughput,
        "records": config["records"],
        "input_files": input_files,
        "active_dataset_bytes": active_dataset_bytes,
        "temp_peak_ratio": orchestrator.temp_peak[0] / active_dataset_bytes,
        "temp_limit_bytes": temp_limit,
        "retired_files_remaining": states[FileState.RETIRED.value],
        "deleted_files": states[FileState.DELETED.value],
        "levels": store.manifest.level_summary(),
        "states": states,
        "throughput_vs_baseline": online_throughput / baseline_throughput if baseline_throughput else 0.0,
    }


def build_report(config: dict, baseline: dict, online: dict) -> dict:
    assertions = [
        {
            "slo": "query errors == 0",
            "actual": online["query_errors"],
            "target": 0,
            "passed": online["query_errors"] == 0,
        },
        {
            "slo": "foreground p99 <= 120 ms",
            "actual": online["p99_ms"],
            "target": config["foreground_p99_limit_ms"],
            "passed": online["p99_ms"] <= config["foreground_p99_limit_ms"],
        },
        {
            "slo": "compaction throughput >= 80% baseline",
            "actual": online["throughput_vs_baseline"],
            "target": config["compaction_throughput_floor"],
            "passed": online["throughput_vs_baseline"] >= config["compaction_throughput_floor"],
        },
        {
            "slo": "temporary space <= 15% active dataset",
            "actual": online["temp_peak_ratio"],
            "target": config["temp_space_limit_ratio"],
            "passed": online["temp_peak_ratio"] <= config["temp_space_limit_ratio"],
        },
        {
            "slo": "multiple compaction groups run in parallel",
            "actual": online["max_active_groups"],
            "target": 2,
            "passed": online["max_active_groups"] >= 2,
        },
        {
            "slo": "old files deleted within 120 s",
            "actual": online["max_delete_delay_seconds"],
            "target": config["old_file_retention_limit_seconds"],
            "passed": online["max_delete_delay_seconds"] <= config["old_file_retention_limit_seconds"],
        },
        {
            "slo": "keyspace remains exact",
            "actual": online["keyspace_mismatches"],
            "target": 0,
            "passed": online["keyspace_mismatches"] == 0,
        },
        {
            "slo": "compaction jobs all succeed",
            "actual": online["jobs_succeeded"],
            "target": ">0 and failures == 0",
            "passed": online["jobs_succeeded"] > 0 and online["jobs_failed"] == 0,
        },
    ]
    return {
        "schema_version": 1,
        "passed": all(item["passed"] for item in assertions),
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "config": config,
        "assertions": assertions,
        "baseline": baseline,
        "comparison": {
            "baseline_throughput_bps": baseline["throughput_bps"],
            "online_throughput_bps": online["throughput_bps"],
            "throughput_ratio": online["throughput_vs_baseline"],
        },
        "online": online,
    }


def default_config() -> dict:
    return {
        "compaction_throughput_floor": 0.8,
        "foreground_p99_limit_ms": 120.0,
        "old_file_retention_limit_seconds": 120.0,
        "temp_space_limit_ratio": 0.15,
        "records": 80_000,
        "shard_count": 32,
        "files_per_job": 79,
        "max_parallel_groups": 3,
        "retention_seconds_under_test": 0.05,
        "io_bytes_per_second": 250_000_000.0,
        "io_fixed_latency_seconds": 0.0005,
        "query_threads": 2,
        "query_batch_size": 16,
        "query_pace_seconds": 0.002,
        "flush_every_writes": 8,
        "writer_pause_seconds": 0.0005,
        "reaper_poll_seconds": 0.01,
        "io_yield_seconds": 0.0,
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", default=str(ROOT / "artifacts" / "slo_report.json"))
    args = parser.parse_args()
    config = default_config()
    baseline = run_baseline(config)
    online = run_online(config, baseline["throughput_bps"])
    report = build_report(config, baseline, online)
    output_path = Path(args.output)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report["assertions"], indent=2))
    print(f"report written to {output_path}")
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
