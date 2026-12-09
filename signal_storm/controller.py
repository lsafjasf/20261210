"""Threaded signal-storm scheduler with idempotent tasks and control signals."""

from __future__ import annotations

import threading
import time
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from .metrics import PercentileTracker
from .types import (
    CloseReport,
    ControlGate,
    ControlKind,
    DuplicateTaskError,
    Lifecycle,
    MetricsSnapshot,
    RejectedError,
    SignalRecord,
    StormConvergenceError,
    StormInactiveError,
    TaskRecord,
    TaskStatus,
)

TaskHandler = Callable[[str, Any], Any]


def _default_handler(task_id: str, payload: Any) -> dict[str, Any]:
    return {"task_id": task_id, "payload": payload, "processed": True}


@dataclass(frozen=True)
class TaskHandle:
    """Opaque handle returned for an accepted or idempotently replayed task."""

    mode: "SignalStormMode"
    task_id: str

    def wait(self, timeout_s: float = 10.0) -> TaskRecord:
        return self.mode.wait_for_task(self.task_id, timeout_s)

    @property
    def record(self) -> TaskRecord:
        return self.mode.get_task(self.task_id)


class SignalStormMode:
    """Explicitly enabled/disabled mode for continuous interleaved signals.

    Every task ID is registered before it enters the single FIFO ready deque.
    Workers claim a task by atomically transitioning ``PENDING -> RUNNING``;
    therefore retries, duplicate submissions, pause/resume and terminate bursts
    cannot cause two executions of the same task. Accepted tasks are retained
    until a terminal state and ``close`` drains them before the mode exits.
    """

    def __init__(
        self,
        handler: TaskHandler | None = None,
        *,
        workers: int = 16,
        max_outstanding: int = 2048,
        admission_timeout_s: float = 0.0,
        signal_history: int = 10_000,
        clock_ns: Callable[[], int] = time.perf_counter_ns,
    ) -> None:
        if workers < 1:
            raise ValueError("workers must be >= 1")
        if max_outstanding < 1:
            raise ValueError("max_outstanding must be >= 1")
        if admission_timeout_s < 0:
            raise ValueError("admission_timeout_s must be >= 0")

        self._handler = handler or _default_handler
        self._workers_count = workers
        self._max_outstanding = max_outstanding
        self._admission_timeout_s = admission_timeout_s
        self._clock_ns = clock_ns

        self._cond = threading.Condition()
        self._lifecycle = Lifecycle.OFF
        self._gate = ControlGate.RUNNING
        self._closing = False
        self._shutdown = threading.Event()

        self._tasks: dict[str, TaskRecord] = {}
        self._ready: deque[str] = deque()
        self._signal_ids: dict[str, SignalRecord] = {}
        self._signal_log: deque[SignalRecord] = deque(maxlen=signal_history)

        self._worker_threads: list[threading.Thread] = []
        self._active_workers = 0
        self._outstanding = 0
        self._signal_sequence = 0

        self.submit_calls = 0
        self.accepted_new = 0
        self.idempotent_replays = 0
        self.duplicate_conflicts = 0
        self.rejected = 0
        self.rejected_capacity = 0
        self.rejected_inactive = 0
        self.rejected_timeout = 0
        self.signal_calls = 0
        self.signals_applied = 0
        self.duplicate_signals = 0
        self.tasks_completed = 0
        self.tasks_failed = 0

        self.admission_latency = PercentileTracker()
        self.signal_latency = PercentileTracker()
        self.queue_wait_latency = PercentileTracker()
        self.execution_latency = PercentileTracker()
        self.end_to_end_latency = PercentileTracker()

    def __enter__(self) -> "SignalStormMode":
        return self.open()

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> bool:
        self.close()
        return False

    def open(self) -> "SignalStormMode":
        """Explicitly enable storm mode and start its worker pool."""
        with self._cond:
            if self._lifecycle is Lifecycle.ACTIVE:
                return self
            if self._lifecycle is Lifecycle.CLOSED:
                raise StormInactiveError("closed SignalStormMode cannot be reopened")
            self._lifecycle = Lifecycle.ACTIVE
            self._gate = ControlGate.RUNNING
            self._closing = False
            self._shutdown.clear()
            for worker_id in range(self._workers_count):
                thread = threading.Thread(
                    target=self._worker_loop,
                    args=(worker_id,),
                    name=f"signal-storm-worker-{worker_id}",
                    daemon=True,
                )
                thread.start()
                self._worker_threads.append(thread)
            self._cond.notify_all()
        return self

    def close(self, timeout_s: float = 10.0) -> CloseReport:
        """Explicitly exit storm mode after draining every accepted task."""
        if timeout_s <= 0:
            raise ValueError("timeout_s must be > 0")
        started = self._clock_ns()
        with self._cond:
            if self._lifecycle is Lifecycle.OFF:
                self._lifecycle = Lifecycle.CLOSED
                self._shutdown.set()
                return self._build_close_report(started, True)
            if self._lifecycle is Lifecycle.CLOSED:
                return self._build_close_report(started, True)

            self._lifecycle = Lifecycle.STOPPING
            self._closing = True
            # Graceful exit has priority over a paused/terminated dispatch gate.
            self._gate = ControlGate.RUNNING
            self._cond.notify_all()

            deadline_ns = started + int(timeout_s * 1_000_000_000)
            while self._outstanding > 0:
                remaining_ns = deadline_ns - self._clock_ns()
                if remaining_ns <= 0:
                    snapshot = self.snapshot()
                    raise StormConvergenceError(
                        f"storm did not converge within {timeout_s:.3f}s: "
                        f"outstanding={self._outstanding}, "
                        f"active={self._active_workers}, "
                        f"ready={len(self._ready)}, "
                        f"metrics={snapshot.metrics.as_dict()}"
                    )
                self._cond.wait(timeout=min(0.05, remaining_ns / 1_000_000_000))

            self._lifecycle = Lifecycle.CLOSED
            self._shutdown.set()
            self._cond.notify_all()

        for thread in self._worker_threads:
            thread.join(timeout=1.0)

        elapsed_s = (self._clock_ns() - started) / 1_000_000_000
        return self._build_close_report(started, True, elapsed_s=elapsed_s)

    def _build_close_report(
        self, started_ns: int, converged: bool, elapsed_s: float | None = None
    ) -> CloseReport:
        if elapsed_s is None:
            elapsed_s = (self._clock_ns() - started_ns) / 1_000_000_000
        with self._cond:
            return CloseReport(
                elapsed_s=elapsed_s,
                converged=converged,
                accepted_new=self.accepted_new,
                tasks_completed=self.tasks_completed,
                tasks_failed=self.tasks_failed,
                rejected=self.rejected,
                signals_applied=self.signals_applied,
                signals_duplicate=self.duplicate_signals,
                final_lifecycle=self._lifecycle,
                final_gate=self._gate,
            )

    def submit(
        self,
        task_id: str,
        payload: Any = None,
        *,
        wait: bool | None = None,
        timeout_s: float | None = None,
    ) -> TaskHandle:
        """Admit a task by stable ID.

        A repeated identical ID is an idempotent replay and returns the existing
        handle without creating another execution. A new task is rejected only
        when the bounded outstanding set is full. ``wait=True`` briefly waits for
        a slot so ordinary short overloads become backpressure rather than loss.
        """
        if not isinstance(task_id, str) or not task_id:
            raise ValueError("task_id must be a non-empty string")

        if wait is None:
            wait = self._admission_timeout_s > 0
        if timeout_s is None:
            timeout_s = self._admission_timeout_s
        if timeout_s < 0:
            raise ValueError("timeout_s must be >= 0")

        call_started_ns = self._clock_ns()
        self.submit_calls += 1

        with self._cond:
            if self._lifecycle is Lifecycle.OFF:
                self._record_rejection("inactive", call_started_ns, task_id)
                raise StormInactiveError("SignalStormMode is not open")
            if self._lifecycle in (Lifecycle.STOPPING, Lifecycle.CLOSED):
                self._record_rejection("inactive", call_started_ns, task_id)
                raise StormInactiveError("SignalStormMode is closing or closed")

            existing = self._tasks.get(task_id)
            if existing is not None:
                if existing.payload != payload:
                    self.duplicate_conflicts += 1
                    raise DuplicateTaskError(
                        f"task_id {task_id!r} was already used with another payload"
                    )
                self.idempotent_replays += 1
                self.admission_latency.record(self._clock_ns() - call_started_ns)
                return TaskHandle(self, task_id)

            if self._outstanding >= self._max_outstanding:
                if not wait:
                    self._record_rejection("capacity", call_started_ns, task_id)
                    raise RejectedError(
                        task_id,
                        "capacity",
                        detail=(
                            f"outstanding={self._outstanding} >= "
                            f"max_outstanding={self._max_outstanding}"
                        ),
                    )

                deadline_ns = call_started_ns + int(timeout_s * 1_000_000_000)
                while self._outstanding >= self._max_outstanding:
                    remaining_ns = deadline_ns - self._clock_ns()
                    if remaining_ns <= 0:
                        self.rejected_timeout += 1
                        self.rejected += 1
                        self.rejected_capacity += 1
                        self.admission_latency.record(
                            self._clock_ns() - call_started_ns
                        )
                        raise RejectedError(
                            task_id,
                            "admission_timeout",
                            detail="admission wait timeout while queue is full",
                        )
                    self._cond.wait(
                        timeout=min(0.01, remaining_ns / 1_000_000_000)
                    )
                    if self._lifecycle is not Lifecycle.ACTIVE:
                        self._record_rejection("inactive", call_started_ns, task_id)
                        raise StormInactiveError(
                            "SignalStormMode stopped while waiting for admission"
                        )

            now_ns = self._clock_ns()
            record = TaskRecord(
                task_id=task_id,
                payload=payload,
                created_ns=call_started_ns,
                admitted_ns=now_ns,
            )
            self._tasks[task_id] = record
            self._ready.append(task_id)
            self._outstanding += 1
            self.accepted_new += 1
            self.admission_latency.record(now_ns - call_started_ns)
            self._cond.notify_all()
            return TaskHandle(self, task_id)

    def try_submit(self, task_id: str, payload: Any = None) -> TaskHandle | None:
        try:
            return self.submit(task_id, payload, wait=False)
        except RejectedError:
            return None

    def _record_rejection(self, reason: str, started_ns: int, task_id: str) -> None:
        self.rejected += 1
        if reason == "capacity":
            self.rejected_capacity += 1
        else:
            self.rejected_inactive += 1
        self.admission_latency.record(self._clock_ns() - started_ns)

    def get_task(self, task_id: str) -> TaskRecord:
        with self._cond:
            try:
                return self._tasks[task_id]
            except KeyError as exc:
                raise KeyError(f"unknown task_id: {task_id!r}") from exc

    def wait_for_task(self, task_id: str, timeout_s: float = 10.0) -> TaskRecord:
        deadline_ns = self._clock_ns() + int(timeout_s * 1_000_000_000)
        with self._cond:
            while True:
                record = self._tasks.get(task_id)
                if record is not None and record.status in (
                    TaskStatus.DONE,
                    TaskStatus.FAILED,
                ):
                    return record
                remaining_ns = deadline_ns - self._clock_ns()
                if remaining_ns <= 0:
                    raise StormConvergenceError(f"task {task_id!r} did not settle")
                self._cond.wait(timeout=min(0.05, remaining_ns / 1_000_000_000))

    def wait_for_all(self, timeout_s: float = 10.0) -> int:
        """Wait for all currently admitted tasks to reach a terminal state."""
        deadline_ns = self._clock_ns() + int(timeout_s * 1_000_000_000)
        with self._cond:
            while self._outstanding > 0:
                remaining_ns = deadline_ns - self._clock_ns()
                if remaining_ns <= 0:
                    raise StormConvergenceError(
                        f"{self._outstanding} admitted tasks remain unfinished"
                    )
                self._cond.wait(timeout=min(0.05, remaining_ns / 1_000_000_000))
            return self.tasks_completed

    def send_signal(
        self,
        kind: ControlKind | str,
        signal_id: str | None = None,
    ) -> SignalRecord:
        """Apply one pause/resume/terminate signal exactly once by ID.

        Signal IDs are deduplicated. A replayed ID returns the original record
        and does not reapply its old gate transition, so duplicated storm
        delivery cannot oscillate the state machine.
        """
        if isinstance(kind, str):
            kind = ControlKind(kind)
        received_ns = self._clock_ns()
        self.signal_calls += 1

        with self._cond:
            if self._lifecycle is Lifecycle.OFF:
                raise StormInactiveError("cannot send signal while mode is off")
            if self._lifecycle is Lifecycle.CLOSED:
                raise StormInactiveError("cannot send signal after mode closed")

            if signal_id is None:
                signal_id = f"signal-{self._signal_sequence + 1:012d}"

            original = self._signal_ids.get(signal_id)
            if original is not None:
                self.duplicate_signals += 1
                return original

            self._signal_sequence += 1
            gate_before = self._gate
            if kind is ControlKind.PAUSE:
                self._gate = ControlGate.PAUSED
            elif kind is ControlKind.RESUME:
                self._gate = ControlGate.RUNNING
            elif kind is ControlKind.TERMINATE:
                self._gate = ControlGate.TERMINATED
            else:  # pragma: no cover - enum prevents this
                raise ValueError(f"unsupported control signal: {kind!r}")

            record = SignalRecord(
                signal_id=signal_id,
                kind=kind,
                sequence=self._signal_sequence,
                received_ns=received_ns,
                applied_ns=self._clock_ns(),
                gate_before=gate_before,
                gate_after=self._gate,
            )
            self._signal_ids[signal_id] = record
            self._signal_log.append(record)
            self.signals_applied += 1
            self.signal_latency.record(record.apply_latency_ns)
            self._cond.notify_all()
            return record

    def pause(self, signal_id: str | None = None) -> SignalRecord:
        return self.send_signal(ControlKind.PAUSE, signal_id)

    def resume(self, signal_id: str | None = None) -> SignalRecord:
        return self.send_signal(ControlKind.RESUME, signal_id)

    def terminate(self, signal_id: str | None = None) -> SignalRecord:
        return self.send_signal(ControlKind.TERMINATE, signal_id)

    def signal_audit_log(self) -> list[SignalRecord]:
        with self._cond:
            return list(self._signal_log)

    def control_state(self) -> tuple[Lifecycle, ControlGate]:
        with self._cond:
            return self._lifecycle, self._gate

    def snapshot(self) -> "ModeSnapshot":
        with self._cond:
            metrics = self._metrics_snapshot_locked()
            return ModeSnapshot(
                lifecycle=self._lifecycle,
                gate=self._gate,
                tasks_total=len(self._tasks),
                outstanding=self._outstanding,
                ready_depth=len(self._ready),
                active_workers=self._active_workers,
                signals_known=len(self._signal_ids),
                metrics=metrics,
            )

    def _metrics_snapshot_locked(self) -> MetricsSnapshot:
        admission = self.admission_latency.snapshot_ms()
        signals = self.signal_latency.snapshot_ms()
        queue_wait = self.queue_wait_latency.snapshot_ms()
        execution = self.execution_latency.snapshot_ms()
        end_to_end = self.end_to_end_latency.snapshot_ms()
        return MetricsSnapshot(
            submit_calls=self.submit_calls,
            accepted_new=self.accepted_new,
            idempotent_replays=self.idempotent_replays,
            duplicate_conflicts=self.duplicate_conflicts,
            rejected=self.rejected,
            rejected_capacity=self.rejected_capacity,
            rejected_inactive=self.rejected_inactive,
            rejected_timeout=self.rejected_timeout,
            signals_calls=self.signal_calls,
            signals_applied=self.signals_applied,
            duplicate_signals=self.duplicate_signals,
            tasks_completed=self.tasks_completed,
            tasks_failed=self.tasks_failed,
            admission_ms_p99=admission.get("p99_ms", 0.0),
            signal_apply_ms_p99=signals.get("p99_ms", 0.0),
            queue_wait_ms_p99=queue_wait.get("p99_ms", 0.0),
            execution_ms_p99=execution.get("p99_ms", 0.0),
            end_to_end_ms_p99=end_to_end.get("p99_ms", 0.0),
            admission_ms_max=admission.get("max_ms", 0.0),
            end_to_end_ms_max=end_to_end.get("max_ms", 0.0),
        )

    def metrics_dict(self) -> dict[str, Any]:
        return self.snapshot().metrics.as_dict()


    def _worker_loop(self, worker_id: int) -> None:
        while not self._shutdown.is_set():
            record = self._claim_next(worker_id)
            if record is None:
                with self._cond:
                    self._cond.wait(timeout=0.02)
                continue
            self._run_task(record)

    def _claim_next(self, worker_id: int) -> TaskRecord | None:
        with self._cond:
            while True:
                if self._shutdown.is_set():
                    return None
                if not self._ready:
                    return None

                # A closed gate preserves the FIFO backlog. Only explicit mode
                # shutdown/close overrides it so accepted work is drained.
                gate_open = (
                    self._gate is ControlGate.RUNNING
                    or self._lifecycle is Lifecycle.STOPPING
                )
                if not gate_open:
                    return None

                task_id = self._ready.popleft()
                record = self._tasks.get(task_id)
                if record is None or record.status is not TaskStatus.PENDING:
                    continue

                record.status = TaskStatus.RUNNING
                record.worker_id = worker_id
                record.attempts += 1
                record.executions += 1
                record.started_ns = self._clock_ns()
                self._active_workers += 1
                wait_ns = record.started_ns - record.admitted_ns
                self.queue_wait_latency.record(max(0, wait_ns))
                return record

    def _run_task(self, record: TaskRecord) -> None:
        try:
            result = self._handler(record.task_id, record.payload)
        except Exception as exc:  # noqa: BLE001 - worker must survive task failure
            self._finish_task(record, error=f"{type(exc).__name__}: {exc}")
            return
        self._finish_task(record, result=result)

    def _finish_task(
        self,
        record: TaskRecord,
        *,
        result: Any = None,
        error: str | None = None,
    ) -> None:
        finished_ns = self._clock_ns()
        with self._cond:
            record.finished_ns = finished_ns
            self._active_workers -= 1
            self._outstanding -= 1
            self.execution_latency.record(max(0, finished_ns - record.started_ns))
            self.end_to_end_latency.record(
                max(0, finished_ns - record.admitted_ns)
            )
            if error is None:
                record.status = TaskStatus.DONE
                record.result = result
                self.tasks_completed += 1
            else:
                record.status = TaskStatus.FAILED
                record.error = error
                self.tasks_failed += 1
            self._cond.notify_all()


@dataclass(frozen=True)
class ModeSnapshot:
    lifecycle: Lifecycle
    gate: ControlGate
    tasks_total: int
    outstanding: int
    ready_depth: int
    active_workers: int
    signals_known: int
    metrics: MetricsSnapshot
