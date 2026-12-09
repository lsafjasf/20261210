"""Background deadlock detector with controlled cycle breaking.

The detector periodically scans the wait-for graph. When a cycle is found it
picks exactly one victim, the cheapest task to sacrifice, and aborts only
that task, so the instance keeps running and every other task (including all
healthy ones) is untouched.

Victim policy (min tuple wins):
1. lowest priority        -> protects important tasks, bounds low-prio aborts
2. fewest held locks      -> cheapest rollback
3. lowest task id         -> deterministic, stable choice
"""

from __future__ import annotations

import threading
from typing import Callable

from .manager import LockManager
from .metrics import Metrics


class DeadlockDetector:
    def __init__(
        self,
        manager: LockManager,
        metrics: Metrics,
        priority_of: Callable[[str], int],
        interval: float = 0.005,
    ) -> None:
        self._manager = manager
        self._metrics = metrics
        self._priority_of = priority_of
        self._interval = interval
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        self._thread = threading.Thread(
            target=self._run, name="deadlock-detector", daemon=True
        )
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=2)

    def scan_once(self) -> list[str] | None:
        """One detection pass; returns the broken cycle, if any."""
        with self._manager.condition:
            cycle = self._manager.find_cycle()
            if not cycle:
                return None
            victim = self._select_victim(cycle)
            if self._manager.abort_victim(victim, tuple(cycle)):
                self._metrics.record_cycle_broken(victim, tuple(cycle))
            return cycle

    def _select_victim(self, cycle: list[str]) -> str:
        return min(
            cycle,
            key=lambda t: (self._priority_of(t), self._manager.held_count(t), t),
        )

    def _run(self) -> None:
        while not self._stop.wait(self._interval):
            self.scan_once()
