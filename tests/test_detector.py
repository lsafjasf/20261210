import threading
import time
import unittest

from deadlock_guard import (
    DeadlockDetector,
    LockManager,
    Metrics,
    Task,
    TaskExecutor,
)


def make_deadlock_pair(barrier, r1, r2):
    """Two task bodies guaranteed to deadlock: each grabs one lock, syncs,
    then requests the other's lock. The barrier only arms on the first
    attempt so a retried victim does not wait on a barrier its partner
    has already passed."""

    def first(ctx):
        ctx.acquire(r1)
        if ctx.attempt == 0:
            barrier.wait(timeout=5)
        ctx.acquire(r2)
        ctx.release(r2)
        ctx.release(r1)

    def second(ctx):
        ctx.acquire(r2)
        if ctx.attempt == 0:
            barrier.wait(timeout=5)
        ctx.acquire(r1)
        ctx.release(r1)
        ctx.release(r2)

    return first, second


class TestDeadlockDetector(unittest.TestCase):
    def setUp(self):
        self.metrics = Metrics()
        self.manager = LockManager()
        self.executor = TaskExecutor(8, self.manager, self.metrics)
        self.detector = DeadlockDetector(
            self.manager, self.metrics, self.executor.priority_of, interval=0.002
        )
        self.detector.start()

    def tearDown(self):
        self.detector.stop()
        self.executor.shutdown()

    def test_cycle_broken_and_both_tasks_complete(self):
        barrier = threading.Barrier(2)
        fa, fb = make_deadlock_pair(barrier, "r1", "r2")
        self.executor.submit(Task(fn=fa, priority=0, healthy=False, task_id="low-a"))
        self.executor.submit(Task(fn=fb, priority=0, healthy=False, task_id="low-b"))
        self.executor.wait_all(timeout=5)

        snap = self.metrics.snapshot()
        self.assertEqual(snap["completed"], 2)
        self.assertEqual(snap["failed"], 0)
        self.assertEqual(snap["cycles_broken"], 1)
        self.assertEqual(snap["aborts_total"], 1)

    def test_victim_is_the_low_priority_task(self):
        barrier = threading.Barrier(2)
        fa, fb = make_deadlock_pair(barrier, "r3", "r4")
        self.executor.submit(Task(fn=fa, priority=10, healthy=False, task_id="high"))
        self.executor.submit(Task(fn=fb, priority=0, healthy=False, task_id="low"))
        self.executor.wait_all(timeout=5)

        snap = self.metrics.snapshot()
        self.assertEqual(snap["completed"], 2)
        self.assertEqual(snap["aborts_by_priority"], {0: 1})

    def test_healthy_tasks_never_aborted(self):
        barrier = threading.Barrier(2)
        fa, fb = make_deadlock_pair(barrier, "r5", "r6")
        self.executor.submit(Task(fn=fa, priority=0, healthy=False, task_id="dl-a"))
        self.executor.submit(Task(fn=fb, priority=0, healthy=False, task_id="dl-b"))

        def healthy_body(ctx):
            ctx.acquire("shared")
            time.sleep(0.001)
            ctx.release("shared")

        for i in range(50):
            self.executor.submit(Task(fn=healthy_body, priority=0, task_id=f"h{i}"))
        self.executor.wait_all(timeout=10)

        snap = self.metrics.snapshot()
        self.assertEqual(snap["completed"], 52)
        self.assertEqual(snap["healthy_aborts"], 0)
        self.assertEqual(snap["false_aborts"], 0)


if __name__ == "__main__":
    unittest.main()
