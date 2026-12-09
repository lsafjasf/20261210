"""Deterministic crash, slow-disk, and concurrency laboratory.

The in-process matrix uses :class:`FaultyDisk` so a simulated power loss rolls
volatile state back to the last fsync barrier.  A separate subprocess matrix
kills a real multi-producer writer with ``SIGKILL`` and recovers its directory.
"""

from __future__ import annotations
import json
import os
import random
import shutil
import signal
import subprocess
import sys
import threading
import time
from collections import Counter
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from .group import GroupCommitLog
from .log import BatchCommitLog
from .recovery import recover_directory
from .storage import FaultConfig, FaultyDisk, FaultyStorage, SimulatedPowerLoss

REPO_ROOT = Path(__file__).resolve().parents[1]


class AckLedger:
    """Thread-safe oracle of records returned successfully to callers."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.expected: dict[int, bytes] = {}
        self.acks: list[dict[str, Any]] = []

    def record(self, ack: Any, records: list[bytes]) -> None:
        with self._lock:
            for lsn, payload in zip(
                range(ack.base_lsn, ack.last_lsn + 1), records
            ):
                self.expected[lsn] = payload
            self.acks.append(ack.to_dict())

    def verify(self, report: Any) -> dict[str, Any]:
        recovered = {record.lsn: record.payload for record in report.records}
        missing: list[dict[str, Any]] = []
        mismatched: list[dict[str, Any]] = []
        for lsn, payload in sorted(self.expected.items()):
            actual = recovered.get(lsn)
            if actual is None:
                missing.append({"lsn": lsn, "payload_sha256": _sha(payload)})
            elif actual != payload:
                mismatched.append({"lsn": lsn, "expected_sha256": _sha(payload),
                                   "actual_sha256": _sha(actual)})
        return {
            "acknowledged_batches": len(self.acks),
            "acknowledged_records": len(self.expected),
            "recovered_records": len(report.records),
            "missing_acked": missing,
            "payload_mismatches": mismatched,
            "duplicate_lsn_events": len(report.duplicate_lsns),
            "conflicts": report.conflicts,
            "lsn_sequence_ok": report.lsn_sequence_ok,
            "digest": report.digest,
        }


def _sha(payload: bytes) -> str:
    import hashlib

    return hashlib.sha256(payload).hexdigest()


@dataclass
class CrashSeedResult:
    seed: int
    passed: bool
    rounds: int
    producer_count: int
    commits_per_producer: int
    batch_size: int
    acknowledged_batches: int
    acknowledged_records: int
    recovered_records: int
    missing_acked: list[dict[str, Any]] = field(default_factory=list)
    payload_mismatches: list[dict[str, Any]] = field(default_factory=list)
    duplicate_lsn_events: int = 0
    conflict_count: int = 0
    unexpected_errors: list[str] = field(default_factory=list)
    anomaly_kinds: dict[str, int] = field(default_factory=dict)
    disk_events: dict[str, int] = field(default_factory=dict)
    max_recovery_seconds: float = 0.0
    recovery_budget_seconds: float = 10.0
    commit_mode: str = "strict"

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _payload(seed: int, round_index: int, producer: int, batch: int, item: int) -> bytes:
    return f"wcrash|{seed}|{round_index}|{producer}|{batch}|{item}".encode("ascii")


def run_crash_seed(
    seed: int,
    *,
    rounds: int = 3,
    producers: int = 4,
    commits_per_producer: int = 6,
    batch_size: int = 2,
    segment_max_bytes: int = 512,
    crash_delay_range: tuple[float, float] = (0.002, 0.055),
    write_delay_seconds: float = 0.0002,
    fsync_delay_seconds: float = 0.0008,
    recovery_budget_seconds: float = 10.0,
    use_group_commit: bool = False,
    group_flush_interval_ms: float = 1.0,
) -> CrashSeedResult:
    ledger = AckLedger()
    unexpected_errors: list[str] = []
    max_recovery = 0.0

    disk = FaultyDisk(
        FaultConfig(
            seed=seed * 100003,
            write_delay_seconds=write_delay_seconds,
            fsync_delay_seconds=fsync_delay_seconds,
        )
    )
    log_class = GroupCommitLog if use_group_commit else BatchCommitLog
    for round_index in range(rounds):
        storage = FaultyStorage(disk)
        log_kwargs: dict[str, Any] = {
            "storage": storage,
            "segment_max_bytes": segment_max_bytes,
            "acquire_process_lock": False,
        }
        if use_group_commit:
            log_kwargs["flush_interval_ms"] = group_flush_interval_ms
        log = log_class(**log_kwargs)
        barrier = threading.Barrier(producers)
        round_errors: list[str] = []
        rng = random.Random(seed * 7919 + round_index * 131)
        crash_delay = rng.uniform(*crash_delay_range)

        def producer(producer_id: int) -> None:
            try:
                barrier.wait(timeout=5)
                for batch_index in range(commits_per_producer):
                    records = [
                        _payload(seed, round_index, producer_id, batch_index, item_index)
                        for item_index in range(batch_size)
                    ]
                    try:
                        ack = log.commit_batch(records)
                    except SimulatedPowerLoss:
                        return
                    ledger.record(ack, records)
            except BaseException as exc:  # laboratory records any non-crash failure
                round_errors.append(f"producer-{producer_id}: {type(exc).__name__}: {exc}")

        threads = [
            threading.Thread(target=producer, args=(producer_id,),
                             name=f"crash-p{seed}-r{round_index}-{producer_id}")
            for producer_id in range(producers)
        ]
        for thread in threads:
            thread.start()

        def power_watchdog() -> None:
            time.sleep(crash_delay)
            disk.power_loss()

        watchdog = threading.Thread(target=power_watchdog, name="crash-watchdog", daemon=True)
        watchdog.start()
        for thread in threads:
            thread.join(timeout=30)
            if thread.is_alive():
                round_errors.append(f"producer thread did not finish: {thread.name}")
        watchdog.join(timeout=2)
        if watchdog.is_alive():
            round_errors.append("power watchdog did not finish")

        disk.power_loss()
        recovery_started = time.perf_counter()
        report = recover_directory(FaultyStorage(disk))
        max_recovery = max(max_recovery, time.perf_counter() - recovery_started)
        unexpected_errors.extend(round_errors)

    continuation_storage = FaultyStorage(disk)
    continuation = [f"continuation|{seed}".encode("ascii")]
    try:
        continuation_kwargs: dict[str, Any] = {
            "storage": continuation_storage,
            "segment_max_bytes": segment_max_bytes,
            "acquire_process_lock": False,
        }
        if use_group_commit:
            continuation_kwargs["flush_interval_ms"] = group_flush_interval_ms
        with log_class(**continuation_kwargs) as reopened:
            ack = reopened.commit_batch(continuation)
        ledger.record(ack, continuation)
    except BaseException as exc:
        unexpected_errors.append(f"continuation: {type(exc).__name__}: {exc}")

    final_report = recover_directory(FaultyStorage(disk))
    max_recovery = max(max_recovery, final_report.recovery_seconds)
    verification = ledger.verify(final_report)

    passed = (
        not unexpected_errors
        and not verification["missing_acked"]
        and not verification["payload_mismatches"]
        and not verification["conflicts"]
        and verification["duplicate_lsn_events"] == 0
        and verification["lsn_sequence_ok"]
        and max_recovery <= recovery_budget_seconds
        and verification["acknowledged_records"] > 0
    )
    return CrashSeedResult(
        seed=seed,
        passed=passed,
        rounds=rounds,
        producer_count=producers,
        commits_per_producer=commits_per_producer,
        batch_size=batch_size,
        acknowledged_batches=verification["acknowledged_batches"],
        acknowledged_records=verification["acknowledged_records"],
        recovered_records=verification["recovered_records"],
        missing_acked=verification["missing_acked"],
        payload_mismatches=verification["payload_mismatches"],
        duplicate_lsn_events=verification["duplicate_lsn_events"],
        conflict_count=len(verification["conflicts"]),
        unexpected_errors=unexpected_errors,
        anomaly_kinds=dict(Counter(anomaly.kind for anomaly in final_report.anomalies)),
        disk_events=dict(Counter(event.kind for event in disk.events)),
        max_recovery_seconds=round(max_recovery, 6),
        recovery_budget_seconds=recovery_budget_seconds,
        commit_mode="group" if use_group_commit else "strict",
    )


def run_crash_matrix(seeds: range | list[int] = range(1, 65), **kwargs: Any) -> dict[str, Any]:
    seed_list = list(seeds)
    results = [run_crash_seed(seed, **kwargs) for seed in seed_list]
    failed = [result.to_dict() for result in results if not result.passed]
    total_acked = sum(result.acknowledged_records for result in results)
    max_recovery = max((result.max_recovery_seconds for result in results), default=0.0)
    return {
        "passed": not failed,
        "seed_count": len(seed_list),
        "passed_seeds": sum(result.passed for result in results),
        "failed_seeds": len(failed),
        "total_acknowledged_records": total_acked,
        "max_recovery_seconds": max_recovery,
        "recovery_budget_seconds": kwargs.get("recovery_budget_seconds", 10.0),
        "failures": failed,
        "results": [result.to_dict() for result in results],
    }


def run_subprocess_kill_case(
    workdir: str | Path,
    case_id: int,
    *,
    duration_seconds: float = 0.45,
    producers: int = 8,
    batch_size: int = 2,
    segment_max_bytes: int = 65536,
    recovery_budget_seconds: float = 10.0,
) -> dict[str, Any]:
    work = Path(workdir)
    case_dir = work / f"kill-{case_id:02d}"
    root = case_dir / "wal"
    acks_path = case_dir / "acks.jsonl"
    worker_log = case_dir / "worker.log"
    shutil.rmtree(case_dir, ignore_errors=True)
    case_dir.mkdir(parents=True, exist_ok=True)

    env = os.environ.copy()
    pythonpath = str(REPO_ROOT)
    if env.get("PYTHONPATH"):
        pythonpath += os.pathsep + env["PYTHONPATH"]
    env["PYTHONPATH"] = pythonpath

    with worker_log.open("wb") as log_handle:
        process = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "batchwal.crash_worker",
                "--root",
                str(root),
                "--acks",
                str(acks_path),
                "--producers",
                str(producers),
                "--batch-size",
                str(batch_size),
                "--segment-bytes",
                str(segment_max_bytes),
            ],
            cwd=str(REPO_ROOT),
            env=env,
            stdout=log_handle,
            stderr=subprocess.STDOUT,
        )
        time.sleep(duration_seconds)
        process.kill()
        return_code = process.wait(timeout=10)

    expected: dict[int, bytes] = {}
    acknowledged_batches = 0
    if acks_path.exists():
        for line in acks_path.read_bytes().splitlines():
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                continue
            acknowledged_batches += 1
            for lsn, payload_hex in zip(
                range(event["base_lsn"], event["last_lsn"] + 1),
                event["payloads_hex"],
            ):
                expected[lsn] = bytes.fromhex(payload_hex)

    started = time.perf_counter()
    report = recover_directory(root)
    recovery_seconds = time.perf_counter() - started
    recovered = {record.lsn: record.payload for record in report.records}
    missing = [lsn for lsn in expected if lsn not in recovered]
    mismatched = [lsn for lsn in expected if lsn in recovered and recovered[lsn] != expected[lsn]]

    reopen_error: str | None = None
    continuation_lsn: int | None = None
    try:
        with BatchCommitLog(root, segment_max_bytes=segment_max_bytes) as reopened:
            ack = reopened.commit_batch([b"subprocess-kill-continuation"])
            continuation_lsn = ack.base_lsn
    except BaseException as exc:  # reported by the matrix
        reopen_error = f"{type(exc).__name__}: {exc}"

    final_report = recover_directory(root)
    continuation_payload_present = any(
        record.payload == b"subprocess-kill-continuation" for record in final_report.records
    )
    checks = {
        "process_killed": return_code == -signal.SIGKILL,
        "acknowledgments_recorded": acknowledged_batches > 0,
        "all_acked_records_recovered": not missing,
        "acked_payloads_match": not mismatched,
        "no_conflicting_lsn": not final_report.conflicts,
        "no_duplicate_lsn_output": len(final_report.records) == len(
            {record.lsn for record in final_report.records}
        ),
        "recovery_within_budget": recovery_seconds <= recovery_budget_seconds,
        "reopen_after_kill": (
            reopen_error is None
            and continuation_lsn == report.next_lsn
            and continuation_payload_present
        ),
    }
    return {
        "case_id": case_id,
        "root": str(root),
        "acks_path": str(acks_path),
        "worker_log": str(worker_log),
        "duration_seconds": duration_seconds,
        "return_code": return_code,
        "acknowledged_batches": acknowledged_batches,
        "acknowledged_records": len(expected),
        "pre_reopen_recovered_records": len(report.records),
        "final_recovered_records": len(final_report.records),
        "continuation_lsn": continuation_lsn,
        "missing_lsns": missing[:50],
        "mismatched_lsns": mismatched[:50],
        "recovery_seconds": round(recovery_seconds, 6),
        "reopen_error": reopen_error,
        "anomaly_kinds": dict(Counter(a.kind for a in final_report.anomalies)),
        "checks": checks,
        "passed": all(checks.values()),
    }


def run_subprocess_kill_matrix(workdir: str | Path, *, cases: int = 3) -> dict[str, Any]:
    results = [
        run_subprocess_kill_case(
            workdir,
            case_id + 1,
            duration_seconds=0.35 + case_id * 0.12,
        )
        for case_id in range(max(1, cases))
    ]
    max_recovery = max(result["recovery_seconds"] for result in results)
    return {
        "passed": all(result["passed"] for result in results),
        "cases": len(results),
        "max_recovery_seconds": round(max_recovery, 6),
        "recovery_budget_seconds": 10.0,
        "results": results,
    }
