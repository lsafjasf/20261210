"""Lock manager with wait-for registration and targeted abort support.

Design notes:
- A single condition variable guards holders, FIFO wait queues and the
  wait-for graph, so the detector always scans a consistent snapshot.
- FIFO queues per resource prevent starvation of healthy waiters, which is
  what keeps the p99 latency bounded under contention.
- Aborting is *targeted*: only a task that is currently blocked and part of
  a verified cycle can be aborted, so healthy tasks are never interrupted.
"""

from __future__ import annotations

import threading
from collections import deque
from dataclasses import dataclass, field

from .graph import WaitForGraph


class DeadlockAbort(Exception):
    """Raised inside a victim task's acquire() to force a rollback+retry."""

    def __init__(self, task_id: str, cycle: tuple[str, ...]) -> None:
        super().__init__(f"task {task_id} aborted to break cycle {cycle}")
        self.task_id = task_id
        self.cycle = cycle


@dataclass
class _WaitState:
    task_id: str
    resource: str
    aborted: bool = False
    cycle: tuple[str, ...] = field(default_factory=tuple)


class LockManager:
    def __init__(self, poll_interval: float = 0.002) -> None:
        self._cond = threading.Condition()
        self._holders: dict[str, str] = {}
        self._queues: dict[str, deque[str]] = {}
        self._held: dict[str, set[str]] = {}
        self._waits: dict[str, _WaitState] = {}
        self._graph = WaitForGraph()
        self._poll_interval = poll_interval

    # -- task-facing API -------------------------------------------------

    def acquire(self, task_id: str, resource: str) -> None:
        """Acquire ``resource``; raises DeadlockAbort if this task is chosen
        as a cycle-break victim while waiting."""
        with self._cond:
            queue = self._queues.setdefault(resource, deque())
            holder = self._holders.get(resource)
            if holder is None and not queue:
                self._grant(task_id, resource)
                return
            if task_id in queue:
                raise RuntimeError(f"{task_id} already waiting on {resource}")
            queue.append(task_id)
            wait = _WaitState(task_id, resource)
            self._waits[task_id] = wait
            if holder is not None:
                self._graph.add_edge(task_id, holder)
            try:
                while True:
                    if wait.aborted:
                        queue.remove(task_id)
                        raise DeadlockAbort(task_id, wait.cycle)
                    self._cond.wait(timeout=self._poll_interval)
                    if self._holders.get(resource) is None and queue[0] == task_id:
                        queue.popleft()
                        self._grant(task_id, resource)
                        return
            finally:
                self._graph.remove_waiter(task_id)
                self._waits.pop(task_id, None)

    def release(self, task_id: str, resource: str) -> None:
        with self._cond:
            if self._holders.get(resource) != task_id:
                raise RuntimeError(f"{task_id} does not hold {resource}")
            del self._holders[resource]
            self._held.get(task_id, set()).discard(resource)
            self._cond.notify_all()

    def release_all(self, task_id: str) -> None:
        """Rollback: drop every lock the task holds (used after abort)."""
        with self._cond:
            for resource in self._held.get(task_id, ()):
                if self._holders.get(resource) == task_id:
                    del self._holders[resource]
            self._held[task_id] = set()
            self._cond.notify_all()

    # -- detector-facing API (call with self._cond held) -----------------

    def find_cycle(self) -> list[str] | None:
        return self._graph.find_cycle()

    def held_count(self, task_id: str) -> int:
        return len(self._held.get(task_id, ()))

    def is_waiting(self, task_id: str) -> bool:
        return task_id in self._waits

    def abort_victim(self, task_id: str, cycle: tuple[str, ...]) -> bool:
        """Abort ``task_id`` only if it is still blocked inside ``cycle``.

        Returns False (and aborts nothing) when the wait already resolved,
        which structurally excludes false aborts of healthy tasks.
        """
        wait = self._waits.get(task_id)
        if wait is None or task_id not in cycle:
            return False
        wait.aborted = True
        wait.cycle = tuple(cycle)
        self._cond.notify_all()
        return True

    # -- internals ---------------------------------------------------------

    def _grant(self, task_id: str, resource: str) -> None:
        self._holders[resource] = task_id
        self._held.setdefault(task_id, set()).add(resource)

    @property
    def condition(self) -> threading.Condition:
        return self._cond


class TaskContext:
    """Per-attempt handle passed to task bodies; tracks held locks so a
    rollback releases exactly what this attempt acquired."""

    def __init__(self, task_id: str, manager: LockManager, attempt: int = 0) -> None:
        self.task_id = task_id
        self.attempt = attempt
        self._manager = manager
        self._held: list[str] = []

    def acquire(self, resource: str) -> None:
        self._manager.acquire(self.task_id, resource)
        self._held.append(resource)

    def release(self, resource: str) -> None:
        self._manager.release(self.task_id, resource)
        self._held.remove(resource)

    def rollback(self) -> None:
        self._manager.release_all(self.task_id)
        self._held.clear()

    def release_all(self) -> None:
        for resource in list(reversed(self._held)):
            self._manager.release(self.task_id, resource)
        self._held.clear()
