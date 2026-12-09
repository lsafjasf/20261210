"""Unit and concurrency tests for SignalStormMode."""

from __future__ import annotations

import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor

from signal_storm import (
    ControlGate,
    ControlKind,
    DuplicateTaskError,
    Lifecycle,
    RejectedError,
    SignalStormMode,
    StormInactiveError,
    TaskStatus,
)
from signal_storm.metrics import PercentileTracker


class RecordingHandler:
    def __init__(self) -> None:
        self.calls: list[str] = []
        self.lock = threading.Lock()

    def __call__(self, task_id: str, payload: object) -> str:
        with self.lock:
            self.calls.append(task_id)
        return task_id


class BlockingHandler:
    def __init__(self, blocked_id: str = "blocked") -> None:
        self.blocked_id = blocked_id
        self.started = threading.Event()
        self.release = threading.Event()
        self.calls: list[str] = []

    def __call__(self, task_id: str, payload: object) -> str:
        self.calls.append(task_id)
        if task_id == self.blocked_id:
            self.started.set()
            self.release.wait(timeout=5.0)
        return task_id


class TestLifecycle(unittest.TestCase):
    def test_operations_require_explicit_open(self) -> None:
        mode = SignalStormMode()
        with self.assertRaises(StormInactiveError):
            mode.submit("task-1")
        with self.assertRaises(StormInactiveError):
            mode.pause()

        report = mode.close(timeout_s=1.0)
        self.assertTrue(report.converged)
        self.assertEqual(mode.control_state()[0], Lifecycle.CLOSED)

    def test_context_manager_opens_and_closes(self) -> None:
        handler = RecordingHandler()
        with SignalStormMode(handler, workers=2) as mode:
            handle = mode.submit("task-1", {"value": 1})
            record = handle.wait(timeout_s=2.0)
            self.assertEqual(record.status, TaskStatus.DONE)
            self.assertEqual(mode.control_state(), (Lifecycle.ACTIVE, ControlGate.RUNNING))

        self.assertEqual(handler.calls, ["task-1"])
        self.assertEqual(mode.control_state(), (Lifecycle.CLOSED, ControlGate.RUNNING))

    def test_invalid_constructor_arguments(self) -> None:
        with self.assertRaises(ValueError):
            SignalStormMode(workers=0)
        with self.assertRaises(ValueError):
            SignalStormMode(max_outstanding=0)
        with self.assertRaises(ValueError):
            SignalStormMode(admission_timeout_s=-1)


class TestIdempotency(unittest.TestCase):
    def test_identical_replay_returns_same_task_without_second_execution(self) -> None:
        handler = RecordingHandler()
        mode = SignalStormMode(handler, workers=2)
        mode.open()
        try:
            first = mode.submit("same-id", {"n": 1})
            second = mode.submit("same-id", {"n": 1})
            self.assertEqual(first.task_id, second.task_id)
            record = first.wait(timeout_s=2.0)
            self.assertEqual(record.executions, 1)
            self.assertEqual(handler.calls, ["same-id"])
            metrics = mode.snapshot().metrics
            self.assertEqual(metrics.accepted_new, 1)
            self.assertEqual(metrics.idempotent_replays, 1)
        finally:
            mode.close(timeout_s=2.0)

    def test_same_id_different_payload_is_conflict(self) -> None:
        mode = SignalStormMode(RecordingHandler())
        mode.open()
        try:
            mode.submit("same-id", {"n": 1})
            with self.assertRaises(DuplicateTaskError):
                mode.submit("same-id", {"n": 2})
            self.assertEqual(mode.snapshot().metrics.duplicate_conflicts, 1)
        finally:
            mode.close(timeout_s=2.0)

    def test_concurrent_duplicate_submissions_execute_once(self) -> None:
        handler = RecordingHandler()
        mode = SignalStormMode(handler, workers=4)
        mode.open()
        barrier = threading.Barrier(32)

        def submit_duplicate() -> str:
            barrier.wait()
            return mode.submit("hot-id", {"same": True}).task_id

        try:
            with ThreadPoolExecutor(max_workers=32) as pool:
                task_ids = list(pool.map(lambda _: submit_duplicate(), range(32)))
            self.assertTrue(all(task_id == "hot-id" for task_id in task_ids))
            record = mode.wait_for_task("hot-id", timeout_s=2.0)
            self.assertEqual(record.status, TaskStatus.DONE)
            self.assertEqual(record.executions, 1)
            self.assertEqual(handler.calls.count("hot-id"), 1)
            metrics = mode.snapshot().metrics
            self.assertEqual(metrics.submit_calls, 32)
            self.assertEqual(metrics.accepted_new, 1)
            self.assertEqual(metrics.idempotent_replays, 31)
        finally:
            mode.close(timeout_s=2.0)


class TestControlGate(unittest.TestCase):
    def test_pause_keeps_backlog_fifo_and_resume_drains(self) -> None:
        handler = RecordingHandler()
        mode = SignalStormMode(handler, workers=2)
        mode.open()
        try:
            mode.pause("pause-before-tasks")
            for index in range(6):
                mode.submit(f"paused-{index}", index)

            time.sleep(0.05)
            snapshot = mode.snapshot()
            self.assertEqual(snapshot.ready_depth, 6)
            self.assertEqual(snapshot.active_workers, 0)
            self.assertEqual(handler.calls, [])
            for index in range(6):
                self.assertEqual(
                    mode.get_task(f"paused-{index}").status, TaskStatus.PENDING
                )

            mode.resume("resume-after-pause")
            completed = mode.wait_for_all(timeout_s=2.0)
            self.assertEqual(completed, 6)
            self.assertEqual(sorted(handler.calls), [f"paused-{i}" for i in range(6)])
        finally:
            mode.close(timeout_s=2.0)

    def test_terminate_gate_preserves_tasks_until_resume(self) -> None:
        handler = RecordingHandler()
        mode = SignalStormMode(handler, workers=1)
        mode.open()
        try:
            mode.terminate("terminate-burst")
            mode.submit("terminated-queued-1")
            mode.submit("terminated-queued-2")
            time.sleep(0.05)
            self.assertEqual(mode.snapshot().ready_depth, 2)
            self.assertEqual(handler.calls, [])

            mode.resume("resume-after-terminate")
            mode.wait_for_all(timeout_s=2.0)
            self.assertEqual(
                sorted(handler.calls), ["terminated-queued-1", "terminated-queued-2"]
            )
        finally:
            mode.close(timeout_s=2.0)

    def test_duplicate_signal_does_not_reapply_old_gate(self) -> None:
        mode = SignalStormMode(RecordingHandler())
        mode.open()
        try:
            first = mode.send_signal(ControlKind.PAUSE, "pause-1")
            replay = mode.send_signal(ControlKind.PAUSE, "pause-1")
            self.assertIs(first, replay)
            self.assertEqual(mode.control_state()[1], ControlGate.PAUSED)

            mode.resume("resume-1")
            old_replay = mode.send_signal(ControlKind.PAUSE, "pause-1")
            self.assertIs(old_replay, replay)
            self.assertEqual(mode.control_state()[1], ControlGate.RUNNING)

            metrics = mode.snapshot().metrics
            self.assertEqual(metrics.signals_applied, 2)
            self.assertEqual(metrics.duplicate_signals, 2)
        finally:
            mode.close(timeout_s=2.0)

    def test_close_overrides_pause_and_drains(self) -> None:
        handler = RecordingHandler()
        mode = SignalStormMode(handler, workers=2)
        mode.open()
        mode.pause("pause-before-close")
        handle = mode.submit("drain-on-close")
        report = mode.close(timeout_s=2.0)

        self.assertTrue(report.converged)
        self.assertLessEqual(report.elapsed_s, 10.0)
        self.assertEqual(handle.record.status, TaskStatus.DONE)
        self.assertEqual(handler.calls, ["drain-on-close"])
        self.assertEqual(mode.control_state(), (Lifecycle.CLOSED, ControlGate.RUNNING))


class TestAdmissionAndConvergence(unittest.TestCase):
    def test_full_queue_rejects_and_same_id_retry_succeeds(self) -> None:
        handler = BlockingHandler()
        mode = SignalStormMode(handler, workers=1, max_outstanding=2)
        mode.open()
        try:
            mode.submit("blocked")
            self.assertTrue(handler.started.wait(timeout=1.0))
            mode.submit("queued")

            with self.assertRaises(RejectedError) as immediate:
                mode.submit("overflow", wait=False)
            self.assertEqual(immediate.exception.reason, "capacity")
            self.assertIsNone(mode.try_submit("overflow-try"))

            with self.assertRaises(RejectedError):
                mode.submit("waiting-overflow", wait=True, timeout_s=0.05)

            handler.release.set()
            mode.wait_for_task("blocked", timeout_s=2.0)
            mode.submit("overflow", wait=True, timeout_s=2.0)
            mode.wait_for_all(timeout_s=3.0)
            report = mode.close(timeout_s=3.0)

            self.assertTrue(report.converged)
            self.assertEqual(handler.calls.count("overflow"), 1)
            self.assertEqual(set(handler.calls), {"blocked", "queued", "overflow"})
            metrics = mode.snapshot().metrics
            self.assertGreaterEqual(metrics.rejected, 2)
            self.assertEqual(metrics.tasks_failed, 0)
        finally:
            handler.release.set()

    def test_close_waits_for_inflight_task_within_10_seconds(self) -> None:
        handler = BlockingHandler("slow-task")
        mode = SignalStormMode(handler, workers=1)
        mode.open()
        self.addCleanup(handler.release.set)
        mode.submit("slow-task")
        self.assertTrue(handler.started.wait(timeout=1.0))

        close_result: dict[str, object] = {}
        closer = threading.Thread(
            target=lambda: close_result.setdefault("report", mode.close(timeout_s=10.0))
        )
        closer.start()
        time.sleep(0.1)
        self.assertTrue(closer.is_alive())

        handler.release.set()
        closer.join(timeout=5.0)
        self.assertFalse(closer.is_alive())
        report = close_result["report"]
        self.assertTrue(report.converged)
        self.assertLessEqual(report.elapsed_s, 10.0)


class TestPercentileTracker(unittest.TestCase):
    def test_exact_percentile(self) -> None:
        tracker = PercentileTracker(range(1, 101))
        self.assertEqual(tracker.count(), 100)
        p99 = tracker.percentile_ns(0.99)
        self.assertGreaterEqual(p99, 99)
        self.assertLessEqual(p99, 100)
        snapshot = tracker.snapshot_ms()
        self.assertAlmostEqual(snapshot["p99_ms"], p99 / 1_000_000, places=6)


if __name__ == "__main__":
    unittest.main()
