"""SLO benchmark for the deadlock-guard runtime.

Workload:
- 12000 low-priority + 2000 high-priority healthy tasks that acquire locks
  from a shared pool in a globally consistent order (deadlock-free by
  discipline, so any abort of one of them would be a false abort).
- 8 injected low/low deadlock pairs + 2 injected high/low deadlock pairs,
  each pair guaranteed to form a wait-for cycle via a barrier.

Verified SLOs (exit code 1 on any violation):
- task completion rate            >= 99.9%
- total completion time           <= 10 s
- healthy tasks falsely aborted   == 0
- low-priority tasks aborted      <= 0.1%
- p99 task completion latency     <= 250 ms
"""

from __future__ import annotations

import random
import sys
import threading
import time

from deadlock_guard import (
    DeadlockDetector,
    LockManager,
    Metrics,
    Task,
    TaskExecutor,
)

WORKERS = 64
N_LOW = 12000
N_HIGH = 2000
N_RESOURCES = 64
LOW_LOW_CYCLES = 8
HIGH_LOW_CYCLES = 2
DETECTOR_INTERVAL_S = 0.002

SLO_MIN_COMPLETION_RATE = 0.999
SLO_MAX_WALL_S = 10.0
SLO_MAX_HEALTHY_ABORTS = 0
SLO_MAX_LOW_ABORT_RATE = 0.001
SLO_MAX_P99_MS = 250.0


def healthy_body(ctx, rng_seed: int):
    rng = random.Random(rng_seed)
    resources = sorted(rng.sample(range(N_RESOURCES), 2))
    keys = [f"res-{r}" for r in resources]
    ctx.acquire(keys[0])
    ctx.acquire(keys[1])
    time.sleep(0.0001)
    ctx.release(keys[1])
    ctx.release(keys[0])


def deadlock_body(ctx, barrier, first_res, second_res):
    ctx.acquire(first_res)
    if ctx.attempt == 0:
        barrier.wait(timeout=10)
    ctx.acquire(second_res)
    ctx.release(second_res)
    ctx.release(first_res)


def main() -> int:
    metrics = Metrics()
    manager = LockManager()
    executor = TaskExecutor(WORKERS, manager, metrics)
    detector = DeadlockDetector(
        manager, metrics, executor.priority_of, interval=DETECTOR_INTERVAL_S
    )
    detector.start()

    start = time.perf_counter()

    # Injected deadlocks first so pairs overlap on workers immediately.
    for i in range(LOW_LOW_CYCLES):
        barrier = threading.Barrier(2)
        ra, rb = f"dl-{i}-a", f"dl-{i}-b"
        executor.submit(Task(fn=lambda c, b=barrier, x=ra, y=rb: deadlock_body(c, b, x, y),
                             priority=0, healthy=False, task_id=f"dl-{i}-A"))
        executor.submit(Task(fn=lambda c, b=barrier, x=ra, y=rb: deadlock_body(c, b, y, x),
                             priority=0, healthy=False, task_id=f"dl-{i}-B"))
    for i in range(HIGH_LOW_CYCLES):
        barrier = threading.Barrier(2)
        ra, rb = f"mix-{i}-a", f"mix-{i}-b"
        executor.submit(Task(fn=lambda c, b=barrier, x=ra, y=rb: deadlock_body(c, b, x, y),
                             priority=10, healthy=False, task_id=f"mix-{i}-HIGH"))
        executor.submit(Task(fn=lambda c, b=barrier, x=ra, y=rb: deadlock_body(c, b, y, x),
                             priority=0, healthy=False, task_id=f"mix-{i}-low"))

    for i in range(N_LOW):
        executor.submit(Task(fn=lambda c, s=i: healthy_body(c, s), priority=0,
                             task_id=f"low-{i}"))
    for i in range(N_HIGH):
        executor.submit(Task(fn=lambda c, s=10_000_000 + i: healthy_body(c, s),
                             priority=10, task_id=f"high-{i}"))

    executor.wait_all(timeout=30)
    wall_s = time.perf_counter() - start
    detector.stop()
    executor.shutdown()

    snap = metrics.snapshot()
    total = snap["submitted"]
    completion_rate = snap["completed"] / total if total else 0.0
    low_priority_tasks = N_LOW + 2 * LOW_LOW_CYCLES + HIGH_LOW_CYCLES
    low_aborts = snap["aborts_by_priority"].get(0, 0)
    low_abort_rate = low_aborts / low_priority_tasks
    high_aborts = snap["aborts_by_priority"].get(10, 0)
    p99_ms = metrics.percentile(99)
    max_ms = metrics.percentile(100)

    checks = [
        ("completion rate >= 99.9%", f"{completion_rate:.4%}",
         completion_rate >= SLO_MIN_COMPLETION_RATE),
        ("wall time <= 10 s", f"{wall_s:.2f} s", wall_s <= SLO_MAX_WALL_S),
        ("healthy false aborts == 0", str(snap["healthy_aborts"]),
         snap["healthy_aborts"] == SLO_MAX_HEALTHY_ABORTS),
        ("stale/foreign aborts == 0", str(snap["false_aborts"]),
         snap["false_aborts"] == 0),
        ("high-priority aborts == 0", str(high_aborts), high_aborts == 0),
        ("low-priority aborts <= 0.1%",
         f"{low_abort_rate:.4%} ({low_aborts}/{low_priority_tasks})",
         low_abort_rate <= SLO_MAX_LOW_ABORT_RATE),
        ("p99 latency <= 250 ms", f"{p99_ms:.1f} ms", p99_ms <= SLO_MAX_P99_MS),
        ("max latency <= 10 s", f"{max_ms:.1f} ms", max_ms <= 10_000.0),
    ]

    print(f"tasks={total} completed={snap['completed']} failed={snap['failed']} "
          f"cycles_broken={snap['cycles_broken']} aborts={snap['aborts_total']}")
    ok = True
    for name, shown, passed in checks:
        print(f"  [{'PASS' if passed else 'FAIL'}] {name}: {shown}")
        ok = ok and passed
    print("RESULT:", "PASS" if ok else "FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
