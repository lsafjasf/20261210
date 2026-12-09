"""Deterministic SLO scenarios and benchmark helpers."""

from __future__ import annotations

import os
import shutil
import struct
import tempfile
import threading
import time
import hashlib
from dataclasses import asdict, dataclass
from typing import Optional

from .metrics import CpuPeakSampler, percentile
from .recovery import recover_root
from .tail import TailFollower
from .wal import WalRoller

WORKLOAD_MAGIC = b"WLRW"
WORKLOAD_HEADER = struct.Struct("<4sHI")


def encode_workload_record(writer_id: int, sequence: int, payload_size: int = 64) -> bytes:
    header = WORKLOAD_HEADER.pack(WORKLOAD_MAGIC, writer_id, sequence)
    if payload_size < len(header):
        raise ValueError("payload_size is too small for workload header")
    return header + b"p" * (payload_size - len(header))


def decode_workload_payload(payload: bytes) -> tuple[int, int]:
    magic, writer_id, sequence = WORKLOAD_HEADER.unpack_from(payload)
    if magic != WORKLOAD_MAGIC:
        raise ValueError("bad workload payload magic")
    return writer_id, sequence


@dataclass
class ReaderObservation:
    reader_id: int
    count: int
    lsn_ok: bool
    per_writer_order_ok: bool
    error: Optional[str]
    lsns: list[int]
    segment_ids: list[int]
    payload_keys: list[tuple[int, int]]
    payload_stream_sha256: str

    def to_dict(self) -> dict:
        data = asdict(self)
        data["payload_keys"] = [list(key) for key in self.payload_keys]
        return data


def _reader_worker(
    reader_id: int,
    root: str,
    expected_total: int,
    observations: list[ReaderObservation],
    index: int,
    reader_timeout: float,
) -> None:
    collected = []
    error: Optional[str] = None
    deadline = time.monotonic() + reader_timeout
    try:
        with TailFollower(root, poll_interval=0.001) as follower:
            while len(collected) < expected_total:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    error = f"reader {reader_id} timed out after {len(collected)}/{expected_total}"
                    break
                record = follower.next_record(timeout=min(0.2, remaining))
                if record is not None:
                    collected.append(record)
    except BaseException as exc:  # captured and reported by acceptance
        error = f"{type(exc).__name__}: {exc}"

    order_ok = True
    last_sequence: dict[int, int] = {}
    payload_keys: list[tuple[int, int]] = []
    for record in collected:
        writer_id, sequence = decode_workload_payload(record.payload)
        payload_keys.append((writer_id, sequence))
        if sequence <= last_sequence.get(writer_id, -1):
            order_ok = False
        last_sequence[writer_id] = sequence
    payload_digest = hashlib.sha256(
        b"".join(record.payload for record in collected)
    ).hexdigest()

    observations[index] = ReaderObservation(
        reader_id=reader_id,
        count=len(collected),
        lsn_ok=[record.lsn for record in collected]
        == list(range(1, len(collected) + 1))
        and len(collected) == expected_total,
        per_writer_order_ok=order_ok,
        error=error,
        lsns=[record.lsn for record in collected],
        segment_ids=[record.segment_id for record in collected],
        payload_keys=payload_keys,
        payload_stream_sha256=payload_digest,
    )


def run_rotation_storm(
    root: str,
    *,
    rotations: int = 1000,
    writer_threads: int = 4,
    records_per_writer: int = 250,
    reader_threads: int = 3,
    payload_size: int = 64,
    fsync: bool = True,
    reader_timeout: float = 15.0,
    append_latency_limit_ms: float = 2000.0,
) -> dict:
    """Run 1000 online rotations with concurrent writers and tail readers."""
    os.makedirs(root, exist_ok=True)
    expected_total = writer_threads * records_per_writer
    cpu = CpuPeakSampler(interval_seconds=0.02).start()
    observations: list[ReaderObservation] = [None] * reader_threads  # type: ignore[list-item]
    reader_thread_objs: list[threading.Thread] = []
    wal = WalRoller(root, fsync=fsync, segment_max_bytes=10**12)

    for reader_id in range(reader_threads):
        thread = threading.Thread(
            target=_reader_worker,
            args=(reader_id, root, expected_total, observations, reader_id, reader_timeout),
            name=f"tail-reader-{reader_id}",
            daemon=True,
        )
        thread.start()
        reader_thread_objs.append(thread)

    time.sleep(0.05)
    writer_errors: list[str] = []
    rotator_errors: list[str] = []
    rotation_reports = []
    writer_thread_objs = []
    storm_started = time.perf_counter()

    def writer_worker(writer_id: int) -> None:
        try:
            for sequence in range(records_per_writer):
                payload = encode_workload_record(writer_id, sequence, payload_size)
                wal.append(payload)
        except BaseException as exc:
            writer_errors.append(f"writer {writer_id}: {type(exc).__name__}: {exc}")

    def rotator_worker() -> None:
        try:
            for rotation_index in range(rotations):
                report = wal.rotate(reason="rotation-storm")
                rotation_reports.append(report)
        except BaseException as exc:
            rotator_errors.append(
                f"rotator at {len(rotation_reports)}: {type(exc).__name__}: {exc}"
            )

    for writer_id in range(writer_threads):
        thread = threading.Thread(
            target=writer_worker,
            args=(writer_id,),
            name=f"wal-writer-{writer_id}",
            daemon=True,
        )
        thread.start()
        writer_thread_objs.append(thread)
    rotator_thread = threading.Thread(target=rotator_worker, name="wal-rotator", daemon=True)
    rotator_thread.start()

    for thread in writer_thread_objs:
        thread.join(timeout=30.0)
    rotator_thread.join(timeout=30.0)
    storm_seconds = time.perf_counter() - storm_started

    wal.close()
    for thread in reader_thread_objs:
        thread.join(timeout=reader_timeout + 2.0)

    recovery_started = time.perf_counter()
    reopened = WalRoller(root, fsync=fsync)
    recovery_seconds = time.perf_counter() - recovery_started
    recovery_report = reopened.recovery_report
    recovered_records = list(recovery_report.records)
    reopened.close()

    # Re-run reader comparison against the exact recovered stream. Readers that
    # already finished cannot be mutated, so validate their collected LSNs and
    # payloads through the stored observations plus a direct stream check.
    expected_keys = {
        (writer_id, sequence)
        for writer_id in range(writer_threads)
        for sequence in range(records_per_writer)
    }
    actual_keys = []
    order_ok = True
    last_sequence: dict[int, int] = {}
    for record in recovered_records:
        key = decode_workload_payload(record.payload)
        actual_keys.append(key)
        writer_id, sequence = key
        if sequence <= last_sequence.get(writer_id, -1):
            order_ok = False
        last_sequence[writer_id] = sequence
    exact_key_set = set(actual_keys) == expected_keys and len(actual_keys) == expected_total
    lsn_contiguous = recovery_report.lsn_sequence_ok()
    segment_chain_ok = recovery_report.segment_ids == list(
        range(1, len(recovery_report.segment_ids) + 1)
    )
    rotation_ids_ok = [report.rotation_id for report in rotation_reports] == list(
        range(1, rotations + 1)
    )
    boundary_ids_ok = (
        len(rotation_reports) == rotations
        and rotation_reports[0].old_segment_id == 1
        and rotation_reports[-1].new_segment_id == rotations + 1
        and all(
            report.new_segment_id == report.old_segment_id + 1
            for report in rotation_reports
        )
    )
    stats = wal.stats()
    cpu_metrics = cpu.stop()

    reader_count_ok = len(observations) == reader_threads and all(
        observation is not None and observation.count == expected_total
        and observation.lsn_ok
        and observation.per_writer_order_ok
        and observation.error is None
        for observation in observations
    )
    recovered_lsns = [record.lsn for record in recovered_records]
    recovered_segment_ids = [record.segment_id for record in recovered_records]
    recovered_payload_digest = hashlib.sha256(
        b"".join(record.payload for record in recovered_records)
    ).hexdigest()
    reader_streams_match = all(
        observation is not None
        and observation.lsns == recovered_lsns
        and observation.segment_ids == recovered_segment_ids
        and observation.payload_keys == actual_keys
        and observation.payload_stream_sha256 == recovered_payload_digest
        for observation in observations
    )

    checks = {
        "rotation_count_exact": len(rotation_reports) == rotations,
        "rotation_ids_monotonic": rotation_ids_ok and boundary_ids_ok,
        "writer_errors_zero": not writer_errors,
        "rotator_errors_zero": not rotator_errors,
        "recovered_count_exact": len(recovered_records) == expected_total,
        "lsn_contiguous": lsn_contiguous,
        "segment_ids_contiguous": segment_chain_ok,
        "record_key_set_exact": exact_key_set,
        "per_writer_order_preserved": order_ok,
        "all_tail_readers_complete": reader_count_ok,
        "reader_stream_matches_recovery": reader_streams_match,
        "recovery_within_5_seconds": recovery_seconds <= 5.0,
        "append_max_latency_within_budget": stats["append_max_ms"]
        <= append_latency_limit_ms,
        "cpu_peak_within_2_cores": cpu_metrics["peak_cpu_cores"] <= 2.0,
    }

    return {
        "passed": all(checks.values()),
        "root": root,
        "config": {
            "rotations": rotations,
            "writer_threads": writer_threads,
            "records_per_writer": records_per_writer,
            "expected_records": expected_total,
            "reader_threads": reader_threads,
            "payload_size": payload_size,
            "fsync": fsync,
        },
        "checks": checks,
        "failures": [name for name, passed in checks.items() if not passed],
        "timing": {
            "storm_seconds": round(storm_seconds, 6),
            "recovery_open_seconds": round(recovery_seconds, 6),
            "append_p50_ms": round(stats["append_p50_ms"], 4),
            "append_p95_ms": round(stats["append_p95_ms"], 4),
            "append_p99_ms": round(stats["append_p99_ms"], 4),
            "append_max_ms": round(stats["append_max_ms"], 4),
            "rotation_p50_ms": round(stats["rotation_p50_ms"], 4),
            "rotation_p99_ms": round(stats["rotation_p99_ms"], 4),
            "rotation_max_ms": round(stats["rotation_max_ms"], 4),
        },
        "cpu": cpu_metrics,
        "observations": [observation.to_dict() for observation in observations],
        "writer_errors": writer_errors,
        "rotator_errors": rotator_errors,
        "recovery": {
            "record_count": recovery_report.record_count,
            "segment_ids": recovery_report.segment_ids,
            "truncated_bytes": recovery_report.truncated_bytes,
            "errors": recovery_report.errors,
        },
    }


def run_throughput_comparison(
    workdir: str,
    *,
    rotations: int = 1000,
    records_per_rotation: int = 20,
    payload_size: int = 64,
    fsync: bool = False,
    probes: int = 3,
    minimum_ratio: float = 0.65,
) -> dict:
    """Compare one-segment baseline with exactly ``rotations`` rollovers."""
    os.makedirs(workdir, exist_ok=True)
    records = rotations * records_per_rotation
    payload = b"t" * payload_size
    probe_reports = []

    for probe_index in range(max(1, probes)):
        probe_dir = tempfile.mkdtemp(
            prefix=f"wal-throughput-{probe_index}-", dir=workdir
        )
        baseline_root = os.path.join(probe_dir, "baseline")
        rolling_root = os.path.join(probe_dir, "rolling")

        baseline = WalRoller(baseline_root, fsync=fsync)
        started = time.perf_counter()
        for _ in range(records):
            baseline.append(payload)
        baseline_elapsed = time.perf_counter() - started
        baseline_stats = baseline.stats()
        baseline.close()

        rolling = WalRoller(rolling_root, fsync=fsync)
        started = time.perf_counter()
        for index in range(records):
            rolling.append(payload)
            if (index + 1) % records_per_rotation == 0:
                rolling.rotate(reason="throughput")
        rolling_elapsed = time.perf_counter() - started
        rolling_stats = rolling.stats()
        rolling.close()

        baseline_tps = records / baseline_elapsed
        rolling_tps = records / rolling_elapsed
        ratio = rolling_tps / baseline_tps if baseline_tps else 0.0
        probe_reports.append(
            {
                "probe": probe_index,
                "records": records,
                "rotations": rotations,
                "payload_size": payload_size,
                "fsync": fsync,
                "baseline_elapsed_seconds": round(baseline_elapsed, 6),
                "rolling_elapsed_seconds": round(rolling_elapsed, 6),
                "baseline_records_per_second": round(baseline_tps, 2),
                "rolling_records_per_second": round(rolling_tps, 2),
                "baseline_bytes_per_second": round(
                    baseline_stats["append_bytes"] / baseline_elapsed, 2
                ),
                "rolling_bytes_per_second": round(
                    rolling_stats["append_bytes"] / rolling_elapsed, 2
                ),
                "throughput_ratio": round(ratio, 6),
                "rolling_rotation_max_ms": rolling_stats["rotation_max_ms"],
            }
        )
        shutil.rmtree(probe_dir, ignore_errors=True)

    ratios = [probe["throughput_ratio"] for probe in probe_reports]
    median_ratio = percentile(ratios, 0.50)
    best_ratio = max(ratios)
    return {
        "passed": median_ratio >= minimum_ratio,
        "minimum_ratio": minimum_ratio,
        "median_throughput_ratio": round(median_ratio, 6),
        "best_throughput_ratio": round(best_ratio, 6),
        "records": records,
        "rotations": rotations,
        "records_per_rotation": records_per_rotation,
        "payload_size": payload_size,
        "fsync": fsync,
        "probes": probe_reports,
        "checks": {
            "rotation_throughput_at_least_65_percent": median_ratio >= minimum_ratio,
        },
    }
