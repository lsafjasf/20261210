"""Task executor: runs task bodies on a worker pool with abort+retry.

A task aborted as a cycle-break victim rolls back its locks and retries
transparently, so being chosen as a victim does not reduce the completion
rate - it only costs a small, bounded delay.
"""

from __future__ import annotations

import itertools
import time
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from typing import Callable

from .manager import DeadlockAbort, LockManager, TaskContext
from .metrics import Metrics

MAX_ATTEMPTS = 5


@dataclass
class Task:
    fn: Callable[[TaskContext], None]
    priority: int = 0
    healthy: bool = True
    task_id: str = ""


class TaskExecutor:
    def __init__(
        self,
        workers: int,
        manager: LockManager,
        metrics: Metrics,
    ) -> None:
        self._manager = manager
        self._metrics = metrics
        self._pool = ThreadPoolExecutor(max_workers=workers)
        self._seq = itertools.count()
        self._futures: list[Future] = []
        self._priorities: dict[str, int] = {}

    def priority_of(self, task_id: str) -> int:
        return self._priorities.get(task_id, 0)

    def submit(self, task: Task) -> Future:
        if not task.task_id:
            task.task_id = f"task-{next(self._seq)}"
        self._priorities[task.task_id] = task.priority
        self._metrics.record_submitted()
        future = self._pool.submit(self._run, task)
        self._futures.append(future)
        return future

    def _run(self, task: Task) -> None:
        start = time.perf_counter()
        for attempt in range(MAX_ATTEMPTS):
            ctx = TaskContext(task.task_id, self._manager, attempt)
            try:
                task.fn(ctx)
            except DeadlockAbort:
                ctx.rollback()
                self._metrics.record_abort(task.priority, task.healthy)
                continue
            except Exception:
                ctx.rollback()
                self._metrics.record_failure()
                return
            elapsed_ms = (time.perf_counter() - start) * 1000.0
            self._metrics.record_completion(elapsed_ms)
            return
        self._metrics.record_failure()

    def wait_all(self, timeout: float | None = None) -> None:
        deadline = None if timeout is None else time.monotonic() + timeout
        for future in self._futures:
            remaining = None if deadline is None else max(0.0, deadline - time.monotonic())
            future.result(timeout=remaining)

    def shutdown(self) -> None:
        self._pool.shutdown(wait=True)
