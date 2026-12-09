"""Deterministic virtual clock and min-heap event loop for takeover simulation."""

from __future__ import annotations

import heapq
from dataclasses import dataclass, field
from typing import Callable


@dataclass(order=True)
class _Event:
    run_at: float
    seq: int
    callback: Callable[[], None] = field(compare=False)


class Clock:
    """Virtual clock: time advances only when the event loop has work to do."""

    def __init__(self) -> None:
        self._now = 0.0
        self._heap: list[_Event] = []
        self._seq = 0

    @property
    def now(self) -> float:
        return self._now

    def schedule(self, delay: float, callback: Callable[[], None]) -> None:
        if delay < 0:
            raise ValueError("delay must be non-negative")
        self._seq += 1
        heapq.heappush(self._heap, _Event(self._now + delay, self._seq, callback))

    def run_until(self, deadline: float) -> None:
        while self._heap and self._heap[0].run_at <= deadline:
            event = heapq.heappop(self._heap)
            self._now = event.run_at
            event.callback()

    def advance(self, delta: float) -> None:
        """Move the virtual clock without firing queued events."""
        if delta < 0:
            raise ValueError("delta must be non-negative")
        self._now += delta

    def run_while(self, predicate: Callable[[], bool], hard_stop: float = 1e9) -> None:
        while self._heap and predicate() and self._now < hard_stop:
            event = heapq.heappop(self._heap)
            self._now = event.run_at
            if self._now > hard_stop:
                heapq.heappush(self._heap, event)
                self._now = hard_stop
                break
            event.callback()

    def drain(self, hard_stop: float = 1e9) -> None:
        self.run_while(lambda: True, hard_stop)

    def pending(self) -> int:
        return len(self._heap)
