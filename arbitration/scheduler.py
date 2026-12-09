"""Confirmation scheduler.

A background worker that confirms open conflict cases at their
deadline. The confirmation delay is configurable but bounded by
MAX_CONFIRMATION_DELAY_MS (10 seconds): every case is confirmed no
later than first_submit_ms + confirmation_delay_ms.
"""

from __future__ import annotations

import threading
from typing import Any, List, Optional

from .engine import MAX_CONFIRMATION_DELAY_MS, ConflictArbitrationEngine
from .policy import Decision


class ConfirmationScheduler:
    def __init__(self, engine: ConflictArbitrationEngine, poll_interval_s: float = 0.05, clock=None) -> None:
        if engine.confirmation_delay_ms > MAX_CONFIRMATION_DELAY_MS:
            raise ValueError("confirmation delay must not exceed 10 seconds")
        self.engine = engine
        self.poll_interval_s = poll_interval_s
        self._clock = clock
        self._stop = threading.Event()
        self._wakeup = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self.confirmed_count = 0

    def _now_ms(self) -> int:
        if self._clock is not None:
            return self._clock()
        return self.engine._clock()

    def notify(self) -> None:
        self._wakeup.set()

    def run_once(self, now_ms: Optional[int] = None) -> List[Decision]:
        decisions = self.engine.confirm_due(now_ms=now_ms if now_ms is not None else self._now_ms())
        self.confirmed_count += len(decisions)
        return decisions

    def _loop(self) -> None:
        while not self._stop.is_set():
            self.run_once()
            self._wakeup.wait(self.poll_interval_s)
            self._wakeup.clear()

    def start(self) -> None:
        if self._thread is not None:
            return
        self._thread = threading.Thread(target=self._loop, name="confirmation-scheduler", daemon=True)
        self._thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        self._wakeup.set()
        if self._thread is not None:
            self._thread.join(timeout)
            self._thread = None

    def __enter__(self) -> "ConfirmationScheduler":
        self.start()
        return self

    def __exit__(self, *exc: Any) -> None:
        self.stop()
