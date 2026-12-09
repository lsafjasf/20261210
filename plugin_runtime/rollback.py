"""Rollback controller: retires a faulty generation within a deadline."""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from typing import Callable, Dict


@dataclass(frozen=True)
class RollbackResult:
    generation: str
    elapsed_seconds: float
    met_deadline: bool
    drained_inflight: int


class InFlightTracker:
    """Counts in-flight requests per generation."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._counts: Dict[str, int] = {}

    def admit(self, generation: str) -> None:
        with self._lock:
            self._counts[generation] = self._counts.get(generation, 0) + 1

    def finish(self, generation: str) -> None:
        with self._lock:
            remaining = self._counts.get(generation, 0) - 1
            if remaining <= 0:
                self._counts.pop(generation, None)
            else:
                self._counts[generation] = remaining

    def count(self, generation: str) -> int:
        with self._lock:
            return self._counts.get(generation, 0)


class RollbackController:
    """Rolls a generation back in three steps, bounded by a deadline:

    1. Cut admissions: atomically unpin every traffic tag pointing at the
       generation and mark it draining (new requests fall back to the
       stable default generation).
    2. Drain: wait for in-flight requests on the generation to finish,
       up to the remaining time budget.
    3. Retire: remove the generation from the registry.

    Default deadline is 3.0 seconds (回退在 3 秒内完成).
    """

    def __init__(
        self,
        registry,
        router,
        inflight: InFlightTracker,
        deadline_seconds: float = 3.0,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._registry = registry
        self._router = router
        self._inflight = inflight
        self._deadline = deadline_seconds
        self._clock = clock
        self._sleep = sleep
        self._lock = threading.Lock()

    def rollback(self, generation: str) -> RollbackResult:
        with self._lock:  # serialize concurrent rollbacks
            start = self._clock()
            # Step 1: stop new admissions immediately.
            self._router.unpin_generation(generation)
            self._registry.start_draining(generation)
            # Step 2: drain in-flight requests within the budget.
            drained = 0
            while True:
                remaining = self._inflight.count(generation)
                if remaining == 0:
                    break
                if self._clock() - start >= self._deadline:
                    break
                drained = remaining
                self._sleep(0.005)
            # Step 3: retire the generation.
            self._registry.remove(generation)
            elapsed = self._clock() - start
            return RollbackResult(
                generation=generation,
                elapsed_seconds=elapsed,
                met_deadline=elapsed <= self._deadline,
                drained_inflight=drained,
            )
