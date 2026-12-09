"""Admission queue for low-priority tasks.

Low-priority tasks are only admitted when the controller grants the
low-priority tier enough CPU share; otherwise they wait in a FIFO queue.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import List


@dataclass
class LowPriorityTask:
    task_id: str
    cpu_cost: float
    enqueued_at: float = 0.0


@dataclass
class LowPriorityQueue:
    """FIFO queue whose admission rate follows the granted lp share."""

    _pending: List[LowPriorityTask] = field(default_factory=list)
    _credit: float = 0.0

    def submit(self, task: LowPriorityTask) -> None:
        self._pending.append(task)

    def admit(self, lp_share: float, interval_s: float) -> List[LowPriorityTask]:
        """Admit as many queued tasks as the granted budget allows.

        ``lp_share * interval_s`` CPU-seconds of credit accumulate each
        tick; tasks are admitted in FIFO order while their cost fits.
        """
        self._credit += max(lp_share, 0.0) * interval_s
        admitted: List[LowPriorityTask] = []
        while self._pending and self._pending[0].cpu_cost <= self._credit:
            task = self._pending.pop(0)
            self._credit -= task.cpu_cost
            admitted.append(task)
        return admitted

    @property
    def depth(self) -> int:
        return len(self._pending)
