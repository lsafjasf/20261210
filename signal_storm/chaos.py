"""Deterministic chaos workloads for interleaved control-signal validation."""

from __future__ import annotations

import random
import threading
import time
from collections import Counter
from dataclasses import dataclass, field
from typing import Any

from .controller import SignalStormMode
from .types import ControlKind, RejectedError, TaskStatus


class ExecutionLedger:
    """Thread-safe exact execution counter and deterministic work generator."""

    def __init__(self, work_units: int = 120):
        self.work_units = work_units
        self.calls: Counter[str] = Counter()
        self._lock = threading.Lock()

    def handler(self, task_id: str, payload: Any) -> dict[str, Any]:
        with self._lock:
            self.calls[task_id] += 1

        work_units = self.work_units
        if isinstance(payload, dict):
            work_units = int(payload.get("work_units", work_units))
        checksum = 0
        for index in range(work_units):
            checksum = (checksum + index * 31 + work_units) & 0xFFFFFFFF
        return {"task_id": task_id, "checksum": checksum}

    def execution_counts(self) -> dict[str, int]:
        with self._lock:
            return dict(self.calls)

    def duplicates(self) -> list[str]:
        with self._lock:
            return sorted(task_id for task_id, count in self.calls.items() if count != 1)

    def missing(self, expected_ids: list[str]) -> list[str]:
        with self._lock:
            return sorted(task_id for task_id in expected_ids if self.calls.get(task_id, 0) != 1)


@dataclass(frozen=True)
class ChaosConfig:
    seed: int = 20261210
    task_count: int = 1200
    producer_threads: int = 6
    signal_threads: int = 2
    signals_per_thread: int = 650
    workers: int = 16
    max_outstanding: int = 2048
    admission_timeout_s: float = 0.05
    task_interval_s: tuple[float, float] = (0.0015, 0.0045)
    signal_interval_s: tuple[float, float] = (0.0001, 0.0016)
    duplicate_signal_probability: float = 0.12
    convergence_timeout_s: float = 10.0


@dataclass
class ChaosResult:
    config: ChaosConfig
    expected_task_ids: list[str]
    wall_s: float
    quiesce_s: float
    close_elapsed_s: float
    rejected: int
    submit_calls: int
    rejection_ratio: float
    signals_sent: int
    signals_applied: int
    duplicate_signals: int
    missing: list[str] = field(default_factory=list)
    duplicated: list[str] = field(default_factory=list)
    failed_tasks: int = 0
    p99_admission_ms: float = 0.0
    p99_signal_ms: float = 0.0
    p99_queue_wait_ms: float = 0.0
    p99_execution_ms: float = 0.0
    p99_end_to_end_ms: float = 0.0
    report: dict[str, Any] = field(default_factory=dict)

    @property
    def invariants_ok(self) -> bool:
        return (
            not self.missing
            and not self.duplicated
            and self.failed_tasks == 0
            and self.signals_applied + self.duplicate_signals == self.signals_sent
        )

    def as_dict(self) -> dict[str, Any]:
        data = self.__dict__.copy()
        data["config"] = self.config.__dict__.copy()
        data["invariants_ok"] = self.invariants_ok
        return data


def _submit_worker(
    mode: SignalStormMode,
    ledger: ExecutionLedger,
    producer_index: int,
    task_ids: list[str],
    config: ChaosConfig,
    start_barrier: threading.Barrier,
    errors: list[BaseException],
) -> None:
    rng = random.Random(config.seed * 10_000 + producer_index)
    start_barrier.wait()
    try:
        for index, task_id in enumerate(task_ids):
            payload = {"producer": producer_index, "index": index, "work_units": 96}
            try:
                mode.submit(
                    task_id,
                    payload,
                    wait=True,
                    timeout_s=config.admission_timeout_s,
                )
            except RejectedError:
                # The chaos profile has ample capacity; a rejection here is
                # retried with the same stable ID, which is idempotent.
                for attempt in range(200):
                    try:
                        mode.submit(
                            task_id,
                            payload,
                            wait=True,
                            timeout_s=config.convergence_timeout_s,
                        )
                        break
                    except RejectedError:
                        time.sleep(min(0.02, 0.001 * (attempt + 1)))
                else:
                    raise RuntimeError(f"task {task_id} repeatedly rejected")
            interval = rng.uniform(*config.task_interval_s)
            if interval:
                time.sleep(interval)
    except BaseException as exc:  # noqa: BLE001 - collected by runner
        errors.append(exc)


def _signal_worker(
    mode: SignalStormMode,
    thread_index: int,
    config: ChaosConfig,
    start_barrier: threading.Barrier,
    sent_counter: Counter,
    errors: list[BaseException],
) -> None:
    rng = random.Random(config.seed * 100_000 + thread_index + 7)
    known: list[tuple[str, ControlKind]] = []
    start_barrier.wait()
    try:
        for index in range(config.signals_per_thread):
            if known and rng.random() < config.duplicate_signal_probability:
                signal_id, kind = rng.choice(known)
            else:
                kind = rng.choices(
                    [ControlKind.PAUSE, ControlKind.RESUME, ControlKind.TERMINATE],
                    weights=[0.34, 0.34, 0.32],
                    k=1,
                )[0]
                signal_id = (
                    f"sig-{config.seed}-{thread_index}-{index:06d}-"
                    f"{rng.randrange(1 << 24):06x}"
                )
                known.append((signal_id, kind))
            mode.send_signal(kind, signal_id)
            sent_counter["signals"] += 1
            if rng.random() < 0.25:
                time.sleep(0)
            else:
                time.sleep(rng.uniform(*config.signal_interval_s))
    except BaseException as exc:  # noqa: BLE001 - collected by runner
        errors.append(exc)


def _split_task_ids(task_count: int, producer_threads: int, seed: int) -> list[str]:
    ids: list[str] = []
    for producer_index in range(producer_threads):
        start = round(producer_index * task_count / producer_threads)
        end = round((producer_index + 1) * task_count / producer_threads)
        for task_index in range(start, end):
            ids.append(f"task-{seed}-p{producer_index:02d}-{task_index:06d}")
    if len(ids) != task_count:
        raise RuntimeError("task ID split did not preserve task count")
    return ids


def run_chaos_case(
    config: ChaosConfig | None = None,
    *,
    handler: Any | None = None,
) -> tuple[ChaosResult, SignalStormMode]:
    """Run one seeded storm and return its verification result and mode."""
    cfg = config or ChaosConfig()
    ledger = ExecutionLedger()
    effective_handler = handler or ledger.handler
    mode = SignalStormMode(
        effective_handler,
        workers=cfg.workers,
        max_outstanding=cfg.max_outstanding,
        admission_timeout_s=cfg.admission_timeout_s,
    )
    mode.open()

    expected_ids = _split_task_ids(
        cfg.task_count, cfg.producer_threads, cfg.seed
    )
    ids_by_producer = [
        expected_ids[
            round(index * cfg.task_count / cfg.producer_threads) :
            round((index + 1) * cfg.task_count / cfg.producer_threads)
        ]
        for index in range(cfg.producer_threads)
    ]

    barrier = threading.Barrier(cfg.producer_threads + cfg.signal_threads)
    errors: list[BaseException] = []
    sent_counter = Counter()
    threads: list[threading.Thread] = []

    for producer_index, task_ids in enumerate(ids_by_producer):
        thread = threading.Thread(
            target=_submit_worker,
            args=(mode, ledger, producer_index, task_ids, cfg, barrier, errors),
            name=f"chaos-producer-{producer_index}",
            daemon=True,
        )
        thread.start()
        threads.append(thread)

    for signal_index in range(cfg.signal_threads):
        thread = threading.Thread(
            target=_signal_worker,
            args=(mode, signal_index, cfg, barrier, sent_counter, errors),
            name=f"chaos-signal-{signal_index}",
            daemon=True,
        )
        thread.start()
        threads.append(thread)

    wall_started = time.perf_counter()

    for thread in threads:
        thread.join(timeout=cfg.convergence_timeout_s + 5.0)
        if thread.is_alive():
            errors.append(RuntimeError(f"chaos thread {thread.name} did not finish"))

    if errors:
        mode.close(timeout_s=cfg.convergence_timeout_s)
        raise errors[0]

    storm_ended = time.perf_counter()
    mode.resume(f"final-resume-{cfg.seed}")
    quiesce_started = time.perf_counter()
    completed = mode.wait_for_all(cfg.convergence_timeout_s)
    quiesce_s = time.perf_counter() - quiesce_started

    close_report = mode.close(cfg.convergence_timeout_s)
    wall_s = time.perf_counter() - wall_started
    snapshot = mode.snapshot()
    metrics = snapshot.metrics

    missing = ledger.missing(expected_ids)
    duplicated = ledger.duplicates()
    record_execution_bad = [
        task_id
        for task_id in expected_ids
        if mode.get_task(task_id).executions != 1
        or mode.get_task(task_id).status is not TaskStatus.DONE
    ]
    if record_execution_bad:
        duplicated.extend(f"record:{task_id}" for task_id in record_execution_bad)
        missing.extend(
            f"record-missing:{task_id}"
            for task_id in record_execution_bad
            if mode.get_task(task_id).status is not TaskStatus.DONE
        )

    result = ChaosResult(
        config=cfg,
        expected_task_ids=expected_ids,
        wall_s=wall_s,
        quiesce_s=quiesce_s,
        close_elapsed_s=close_report.elapsed_s,
        rejected=metrics.rejected,
        submit_calls=metrics.submit_calls,
        rejection_ratio=metrics.rejection_ratio,
        signals_sent=metrics.signals_calls,
        signals_applied=metrics.signals_applied,
        duplicate_signals=metrics.duplicate_signals,
        missing=sorted(set(missing)),
        duplicated=sorted(set(duplicated)),
        failed_tasks=metrics.tasks_failed,
        p99_admission_ms=metrics.admission_ms_p99,
        p99_signal_ms=metrics.signal_apply_ms_p99,
        p99_queue_wait_ms=metrics.queue_wait_ms_p99,
        p99_execution_ms=metrics.execution_ms_p99,
        p99_end_to_end_ms=metrics.end_to_end_ms_p99,
        report={
            "storm_threads_ended_at_s": storm_ended - wall_started,
            "completed": completed,
            "close": close_report.as_dict(),
            "metrics": metrics.as_dict(),
        },
    )
    return result, mode


@dataclass(frozen=True)
class AdmissionConfig:
    seed: int = 20261211
    task_count: int = 660
    arrival_rps: float = 1000.0
    workers: int = 8
    handler_s: float = 0.010
    max_outstanding: int = 128
    recovery_timeout_s: float = 10.0
    convergence_timeout_s: float = 10.0


@dataclass
class AdmissionResult:
    config: AdmissionConfig
    expected_task_ids: list[str]
    initial_rejected_ids: list[str]
    edge_rejection_ratio: float
    controller_rejection_ratio: float
    recovery_calls: int
    convergence_s: float
    close_elapsed_s: float
    missing: list[str] = field(default_factory=list)
    duplicated: list[str] = field(default_factory=list)
    failed_tasks: int = 0
    p99_admission_ms: float = 0.0
    p99_end_to_end_ms: float = 0.0
    p99_signal_ms: float = 0.0
    report: dict[str, Any] = field(default_factory=dict)

    @property
    def gates_ok(self) -> bool:
        return (
            self.edge_rejection_ratio <= 0.05
            and self.controller_rejection_ratio <= 0.05
            and not self.missing
            and not self.duplicated
            and self.failed_tasks == 0
            and self.convergence_s <= self.config.convergence_timeout_s
            and self.p99_end_to_end_ms <= 300.0
        )

    def as_dict(self) -> dict[str, Any]:
        data = self.__dict__.copy()
        data["config"] = self.config.__dict__.copy()
        data["gates_ok"] = self.gates_ok
        return data


def run_admission_case(
    config: AdmissionConfig | None = None,
    *,
    extra_handler: Any | None = None,
) -> tuple[AdmissionResult, SignalStormMode]:
    """Run a short overload burst with explicit bounded rejection and recovery."""
    cfg = config or AdmissionConfig()
    ledger = ExecutionLedger(work_units=0)

    def slow_handler(task_id: str, payload: Any) -> dict[str, Any]:
        time.sleep(cfg.handler_s)
        return ledger.handler(task_id, payload)

    mode = SignalStormMode(
        extra_handler or slow_handler,
        workers=cfg.workers,
        max_outstanding=cfg.max_outstanding,
    )
    mode.open()

    expected_ids = [f"admission-{cfg.seed}-{index:06d}" for index in range(cfg.task_count)]
    rejected_ids: list[str] = []
    errors: list[BaseException] = []

    def generator() -> None:
        started = time.perf_counter()
        try:
            for index, task_id in enumerate(expected_ids):
                target_s = index / cfg.arrival_rps
                elapsed_s = time.perf_counter() - started
                if elapsed_s < target_s:
                    time.sleep(target_s - elapsed_s)
                try:
                    mode.submit(task_id, {"sequence": index}, wait=False)
                except RejectedError:
                    rejected_ids.append(task_id)
        except BaseException as exc:  # noqa: BLE001 - collected by runner
            errors.append(exc)

    generator_thread = threading.Thread(target=generator, name="admission-generator")
    generator_thread.start()
    generator_thread.join(timeout=cfg.convergence_timeout_s + 5.0)
    if generator_thread.is_alive():
        mode.close(cfg.convergence_timeout_s)
        raise RuntimeError("admission generator did not finish")
    if errors:
        mode.close(cfg.convergence_timeout_s)
        raise errors[0]

    recovery_calls = 0
    for task_id in rejected_ids:
        for attempt in range(1000):
            recovery_calls += 1
            try:
                mode.submit(
                    task_id,
                    {"sequence": expected_ids.index(task_id), "recovered": True},
                    wait=True,
                    timeout_s=cfg.recovery_timeout_s,
                )
                break
            except RejectedError:
                time.sleep(min(0.02, 0.001 * (attempt + 1)))
        else:  # pragma: no cover - bounded profile should always recover
            raise RuntimeError(f"rejected task {task_id} could not be recovered")

    mode.resume(f"admission-final-resume-{cfg.seed}")
    quiesce_started = time.perf_counter()
    mode.wait_for_all(cfg.convergence_timeout_s)
    convergence_s = time.perf_counter() - quiesce_started
    close_report = mode.close(cfg.convergence_timeout_s)
    metrics = mode.snapshot().metrics

    missing = ledger.missing(expected_ids)
    duplicated = ledger.duplicates()
    bad_records = [
        task_id
        for task_id in expected_ids
        if mode.get_task(task_id).executions != 1
        or mode.get_task(task_id).status is not TaskStatus.DONE
    ]
    if bad_records:
        duplicated.extend(f"record:{task_id}" for task_id in bad_records)
        missing.extend(f"record:{task_id}" for task_id in bad_records)

    result = AdmissionResult(
        config=cfg,
        expected_task_ids=expected_ids,
        initial_rejected_ids=rejected_ids,
        edge_rejection_ratio=len(rejected_ids) / len(expected_ids),
        controller_rejection_ratio=metrics.rejection_ratio,
        recovery_calls=recovery_calls,
        convergence_s=convergence_s,
        close_elapsed_s=close_report.elapsed_s,
        missing=sorted(set(missing)),
        duplicated=sorted(set(duplicated)),
        failed_tasks=metrics.tasks_failed,
        p99_admission_ms=metrics.admission_ms_p99,
        p99_end_to_end_ms=metrics.end_to_end_ms_p99,
        p99_signal_ms=metrics.signal_apply_ms_p99,
        report={
            "close": close_report.as_dict(),
            "metrics": metrics.as_dict(),
            "recovery_calls": recovery_calls,
        },
    )
    return result, mode
