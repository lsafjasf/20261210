#!/usr/bin/env python3
"""Throughput and recovery probes for the crash-consistent batch WAL.

The framing probe compares the CRC-protected batch frame against a minimal
legacy length-prefixed payload using the same stream and no fsync on either
side.  This isolates the overhead of the replayable boundary format.

The durable probe exercises ``GroupCommitLog`` with concurrent producers and
real fsync barriers; recovery time is measured separately by acceptance.
"""

from __future__ import annotations
import argparse
import json
import os
import shutil
import statistics
import struct
import tempfile
import threading
import time
from pathlib import Path

from batchwal import BatchCommitLog, GroupCommitLog, recover_directory
from batchwal.frame import encode_batch_frame, encode_batch_payload

REPO_ROOT = Path(__file__).resolve().parent
DEFAULT_WORKDIR = REPO_ROOT / ".tmp" / "benchmark"
FRAMING_RATIO_BUDGET = 0.80
RECOVERY_BUDGET_SECONDS = 10.0


def write_all_fd(fd: int, data: bytes) -> None:
    view = memoryview(data)
    written = 0
    while written < len(data):
        count = os.write(fd, view[written:])
        if count <= 0:
            raise OSError("short benchmark write")
        written += count


def make_records(seed: int, batch_index: int, count: int, payload_size: int) -> list[bytes]:
    records = []
    for item_index in range(count):
        prefix = f"{seed}:{batch_index}:{item_index}:".encode("ascii")
        if len(prefix) >= payload_size:
            records.append(prefix[:payload_size])
        else:
            records.append(prefix + b"x" * (payload_size - len(prefix)))
    return records


def _framing_probe(
    workdir: Path,
    transactions: int,
    records_per_batch: int,
    payload_size: int,
    framed: bool,
    seed: int,
) -> float:
    workdir.mkdir(parents=True, exist_ok=True)
    path = workdir / f"probe-{os.getpid()}-{threading.get_ident()}-{framed}.log"
    legacy_header = struct.Struct("<4sI")
    started = time.perf_counter()
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
    try:
        for batch_index in range(transactions):
            records = make_records(seed, batch_index, records_per_batch, payload_size)
            if framed:
                frame = encode_batch_frame(
                    batch_id=seed * 1_000_000 + batch_index + 1,
                    base_lsn=batch_index * records_per_batch + 1,
                    records=records,
                )
                write_all_fd(fd, frame)
            else:
                payload = encode_batch_payload(records)
                write_all_fd(fd, legacy_header.pack(b"BCBL", len(payload)))
                write_all_fd(fd, payload)
    finally:
        os.close(fd)
        elapsed = time.perf_counter() - started
        try:
            path.unlink()
        except FileNotFoundError:
            pass
    return transactions / elapsed


def measure_framing_overhead(
    *,
    transactions: int = 20_000,
    records_per_batch: int = 8,
    payload_size: int = 64,
    repeats: int = 5,
    seed: int = 42,
    workdir: Path | None = None,
) -> dict:
    probe_dir = workdir or DEFAULT_WORKDIR / "framing"
    framed_samples = []
    baseline_samples = []
    paired_ratios = []
    for round_index in range(repeats):
        framed_tps = _framing_probe(
            probe_dir, transactions, records_per_batch, payload_size, True, seed + round_index
        )
        baseline_tps = _framing_probe(
            probe_dir, transactions, records_per_batch, payload_size, False, seed + round_index
        )
        framed_samples.append(framed_tps)
        baseline_samples.append(baseline_tps)
        paired_ratios.append(framed_tps / baseline_tps if baseline_tps else 0.0)
    framed_median = statistics.median(framed_samples)
    baseline_median = statistics.median(baseline_samples)
    ratio = statistics.median(paired_ratios)
    return {
        "transactions_per_probe": transactions,
        "records_per_batch": records_per_batch,
        "payload_size_bytes": payload_size,
        "repeats": repeats,
        "framed_tps_median": round(framed_median, 2),
        "legacy_baseline_tps_median": round(baseline_median, 2),
        "throughput_ratio": round(ratio, 6),
        "ratio_method": "median_of_paired_round_ratios",
        "paired_ratios": [round(value, 6) for value in paired_ratios],
        "ratio_budget": FRAMING_RATIO_BUDGET,
        "checks": {"framing_overhead_within_20_percent": ratio >= FRAMING_RATIO_BUDGET},
        "passed": ratio >= FRAMING_RATIO_BUDGET,
        "framed_samples_tps": [round(value, 2) for value in framed_samples],
        "baseline_samples_tps": [round(value, 2) for value in baseline_samples],
    }


def measure_durable_group(
    *,
    workdir: Path,
    producers: int = 16,
    batches_per_producer: int = 100,
    records_per_batch: int = 16,
    payload_size: int = 64,
    flush_interval_ms: float = 2.0,
    seed: int = 7,
) -> dict:
    root = workdir / "durable-group-wal"
    shutil.rmtree(root, ignore_errors=True)
    workdir.mkdir(parents=True, exist_ok=True)
    errors: list[BaseException] = []
    barrier = threading.Barrier(producers + 1)

    with GroupCommitLog(
        root,
        segment_max_bytes=64 * 1024 * 1024,
        flush_interval_ms=flush_interval_ms,
    ) as log:
        def worker(producer_id: int) -> None:
            try:
                barrier.wait(timeout=10)
                for batch_index in range(batches_per_producer):
                    records = make_records(
                        seed,
                        producer_id * 100_000 + batch_index,
                        records_per_batch,
                        payload_size,
                    )
                    log.commit_batch(records)
            except BaseException as exc:  # captured and reported
                errors.append(exc)

        threads = [
            threading.Thread(target=worker, args=(producer_id,), name=f"bench-p{producer_id}")
            for producer_id in range(producers)
        ]
        for thread in threads:
            thread.start()
        barrier.wait(timeout=10)
        started = time.perf_counter()
        for thread in threads:
            thread.join(timeout=60)
        elapsed = time.perf_counter() - started
        group_stats = log.group_stats()

    report = recover_directory(root)
    expected_records = producers * batches_per_producer * records_per_batch
    batch_count = producers * batches_per_producer
    checks = {
        "no_worker_errors": not errors,
        "recovered_exact_record_count": len(report.records) == expected_records,
        "lsn_sequence_contiguous": report.lsn_sequence_ok,
        "no_duplicate_lsn": len(report.duplicate_lsns) == 0,
        "no_conflicts": not report.conflicts,
        "recovery_within_10_seconds": report.recovery_seconds <= RECOVERY_BUDGET_SECONDS,
    }
    return {
        "mode": "GroupCommitLog",
        "producers": producers,
        "batches_per_producer": batches_per_producer,
        "batch_count": batch_count,
        "records_per_batch": records_per_batch,
        "expected_records": expected_records,
        "payload_size_bytes": payload_size,
        "flush_interval_ms": flush_interval_ms,
        "write_seconds": round(elapsed, 6),
        "batch_throughput_tps": round(batch_count / elapsed, 2),
        "record_throughput_rps": round(expected_records / elapsed, 2),
        "recovery_seconds": round(report.recovery_seconds, 6),
        "group_stats": group_stats,
        "errors": [f"{type(exc).__name__}: {exc}" for exc in errors[:5]],
        "checks": checks,
        "passed": all(checks.values()),
    }


def run_benchmark(args: argparse.Namespace) -> dict:
    workdir = Path(args.workdir) if args.workdir else DEFAULT_WORKDIR
    workdir.mkdir(parents=True, exist_ok=True)
    if args.quick:
        framing = measure_framing_overhead(
            transactions=4_000, repeats=3, workdir=workdir / "framing"
        )
        durable = measure_durable_group(
            workdir=workdir,
            producers=8,
            batches_per_producer=25,
            records_per_batch=8,
            flush_interval_ms=1.0,
        )
    else:
        framing = measure_framing_overhead(workdir=workdir / "framing")
        durable = measure_durable_group(workdir=workdir)
    return {
        "tool": "benchmark.py",
        "quick": bool(args.quick),
        "framing_overhead": framing,
        "durable_group_commit": durable,
        "passed": framing["passed"] and durable["passed"],
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--quick", action="store_true", help="small smoke probe")
    parser.add_argument("--workdir", default=None, help="probe working directory")
    parser.add_argument("--output", default=None, help="write JSON report here")
    args = parser.parse_args()
    report = run_benchmark(args)
    text = json.dumps(report, indent=2, ensure_ascii=False)
    if args.output:
        Path(args.output).write_text(text + "\n", encoding="utf-8")
    print(text)
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
