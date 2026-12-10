"""Sanity tests for the slot-capped task executor."""

import asyncio
import threading
import time
import unittest

from task_executor import (
    ExecutorConfig,
    ExecutorClosedError,
    Priority,
    QueueFullError,
    TaskExecutor,
)


def fast_config(**overrides):
    values = dict(
        max_slots=2,
        max_queue=1000,
        aging_tick_s=0.005,
        bypass_timeout_s=0.02,
        low_priority_defer_s=0.05,
        shutdown_timeout_s=5.0,
    )
    values.update(overrides)
    return ExecutorConfig(**values)


class CompletionTest(unittest.TestCase):
    def test_mixed_workload_completes(self):
        with TaskExecutor(fast_config()) as executor:

            def sync_fn(n):
                return sum(range(n))

            async def async_fn(n):
                await asyncio.sleep(0.001)
                return n * 2

            handles = [
                executor.submit(sync_fn, 100, category="sync")
                if i % 2
                else executor.submit(async_fn, i, category="async")
                for i in range(200)
            ]
            results = [h.future.result(5) for h in handles]
        self.assertEqual(len(results), 200)
        metrics = executor.metrics
        self.assertEqual(metrics["completed"], 200)
        self.assertEqual(metrics["failed"], 0)

    def test_task_failure_is_reported_not_raised(self):
        with TaskExecutor(fast_config()) as executor:

            def boom():
                raise ValueError("nope")

            handle = executor.submit(boom)
            with self.assertRaises(ValueError):
                handle.future.result(5)
        self.assertEqual(executor.metrics["failed"], 1)


class BypassTest(unittest.TestCase):
    def test_slow_dependency_bypasses_to_fallback(self):
        with TaskExecutor(fast_config()) as executor:

            async def task():
                async def dependency():
                    await asyncio.sleep(5)
                    return "primary"

                return await executor.run_dependency_with_bypass(
                    dependency(), timeout=0.02, fallback=lambda: "cached"
                )

            handle = executor.submit(task, priority=Priority.HIGH)
            outcome = handle.future.result(5)
        self.assertEqual(outcome.route, "fallback")
        self.assertEqual(outcome.value, "cached")
        metrics = executor.metrics
        self.assertEqual(metrics["bypasses"], 1)
        self.assertEqual(metrics["dependency_timeouts"], 1)
        self.assertEqual(metrics["slot_reallocations"], 1)
        self.assertEqual(metrics["fallback_failures"], 0)

    def test_fast_dependency_uses_primary_route(self):
        with TaskExecutor(fast_config()) as executor:

            async def task():
                async def dependency():
                    await asyncio.sleep(0.001)
                    return "primary"

                return await executor.run_dependency_with_bypass(
                    dependency(), timeout=1.0, fallback=lambda: "cached"
                )

            outcome = executor.submit(task).future.result(5)
        self.assertEqual(outcome.route, "primary")
        self.assertEqual(executor.metrics["bypasses"], 0)

    def test_wait_releases_capacity_for_others(self):
        # One slot, one task waiting on a slow dependency, many sync tasks:
        # everything still completes promptly because the wait is slot-free.
        config = fast_config(max_slots=1)
        with TaskExecutor(config) as executor:

            async def waiting_task():
                async def dependency():
                    await asyncio.sleep(5)
                    return "primary"

                return await executor.run_dependency_with_bypass(
                    dependency(), timeout=0.05, fallback=lambda: "cached"
                )

            def quick_sync():
                return 1

            slow = executor.submit(waiting_task, priority=Priority.HIGH)
            others = [executor.submit(quick_sync) for _ in range(20)]
            start = time.perf_counter()
            for handle in others:
                handle.future.result(5)
            elapsed = time.perf_counter() - start
            slow.future.result(5)
        self.assertLess(elapsed, 1.0)


class AgingTest(unittest.TestCase):
    def test_low_task_promoted_under_normal_pressure(self):
        config = fast_config(max_slots=1, low_priority_defer_s=0.05)
        executor = TaskExecutor(config)
        executor.start()
        try:
            stop = threading.Event()

            def normal_task():
                busy = time.perf_counter() + 0.01
                while time.perf_counter() < busy:
                    pass
                if not stop.is_set():
                    try:
                        executor.submit(normal_task, priority=Priority.NORMAL)
                    except ExecutorClosedError:
                        pass

            def low_task():
                return "low-done"

            first = executor.submit(normal_task, priority=Priority.NORMAL)
            while not first.started_at:
                time.sleep(0.0005)
            low = executor.submit(low_task, priority=Priority.LOW)
            self.assertEqual(low.future.result(5), "low-done")
            stop.set()
            waited_ms = (low.started_at - low.enqueued_at) * 1000.0
        finally:
            executor.shutdown()
        self.assertGreaterEqual(executor.metrics["aging_promotions"], 1)
        # Promoted at 50ms, then waits at most one in-flight NORMAL task.
        self.assertLess(waited_ms, 200.0)

    def test_low_runs_immediately_when_capacity_is_free(self):
        with TaskExecutor(fast_config()) as executor:
            low = executor.submit(lambda: 1, priority=Priority.LOW)
            self.assertEqual(low.future.result(5), 1)
            waited_ms = (low.started_at - low.enqueued_at) * 1000.0
        self.assertLess(waited_ms, 50.0)
        self.assertEqual(executor.metrics["aging_promotions"], 0)


class ResourceCapTest(unittest.TestCase):
    def test_thread_count_stays_fixed_under_load(self):
        config = fast_config(max_slots=3)
        with TaskExecutor(config) as executor:

            def sync_fn():
                time.sleep(0.01)
                return 1

            handles = [executor.submit(sync_fn) for _ in range(60)]
            time.sleep(0.05)
            names = executor.executor_threads()
            for handle in handles:
                handle.future.result(5)
        slot_threads = [n for n in names if n.startswith("task-executor-slot_")]
        self.assertEqual(len(slot_threads), 3)
        self.assertIn("task-executor-loop", names)
        self.assertLessEqual(executor.metrics["peak_slots"], 3)

    def test_queue_full_rejects_submission(self):
        config = fast_config(max_slots=1, max_queue=5)
        with TaskExecutor(config) as executor:
            blocker = threading.Event()

            def blocking():
                blocker.wait(2)

            executor.submit(blocking)
            for _ in range(4):
                executor.submit(lambda: None)
            with self.assertRaises(QueueFullError):
                executor.submit(lambda: None)
            blocker.set()

    def test_submit_after_close_rejected(self):
        executor = TaskExecutor(fast_config())
        executor.start()
        executor.shutdown()
        with self.assertRaises(ExecutorClosedError):
            executor.submit(lambda: None)


if __name__ == "__main__":
    unittest.main()
