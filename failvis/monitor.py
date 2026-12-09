"""Fault injection, degraded-state tracking and recovery coordination.

The monitor is the single authority that decides whether a given flush must
fail, records the resulting :class:`FaultEvent`, marks the store degraded and
drives repair. Recovery runs on a dedicated thread but is serialized with the
store lock so that a repaired journal is always observed atomically.
"""

from __future__ import annotations

import collections
import random
import threading
import time

from .events import FaultEventLog

REASON_DIRECTED = "injected directed flush failure"
REASON_TIMED = "injected timed flush failure"


class FaultMonitor:
    """Coordinates fault injection and recovery for one :class:`PersistentStore`."""

    def __init__(self, event_log: FaultEventLog, repair_callback, *, rng: random.Random | None = None):
        self.events = event_log
        self.repair_callback = repair_callback
        self._rng = rng or random.Random()
        self._lock = threading.RLock()
        self._cond = threading.Condition(self._lock)
        self._targets: dict[str, str] = {}
        self._timed_until = 0.0
        self._timed_rate = 0.0
        self._queue: collections.deque[FaultEvent] = collections.deque()
        self._in_recovery: FaultEvent | None = None
        self._recovered_events: list[FaultEvent] = []
        self._recovery_paused = False
        self._stopped = False
        self._thread = threading.Thread(
            target=self._run, name="failvis-recovery", daemon=True
        )

    def start(self) -> "FaultMonitor":
        self._thread.start()
        return self

    # ------------------------------------------------------------ injection
    def inject_fault(self, target_write_id: str, *, reason: str = REASON_DIRECTED) -> None:
        """Arm a one-shot flush failure for exactly one write id."""
        with self._lock:
            self._targets[target_write_id] = reason
            self._cond.notify_all()

    def inject_count(self, targets: list[str], *, reason: str = REASON_DIRECTED) -> None:
        with self._lock:
            for target in targets:
                self._targets.setdefault(target, reason)
            self._cond.notify_all()

    def start_timed_window(self, duration_s: float, failure_rate: float) -> None:
        if not 0.0 <= failure_rate <= 1.0:
            raise ValueError("failure_rate must be within [0, 1]")
        with self._lock:
            now = time.monotonic()
            self._timed_until = max(self._timed_until, now + duration_s)
            self._timed_rate = failure_rate
            self._cond.notify_all()

    def timed_window_remaining(self) -> float:
        with self._lock:
            return max(0.0, self._timed_until - time.monotonic())

    # ----------------------------------------------------- controller protocol
    def check_write(self, write_id: str) -> dict | None:
        with self._lock:
            reason = self._targets.get(write_id)
            if reason is not None:
                self._targets.pop(write_id, None)
                return {"reason": reason}
            if time.monotonic() < self._timed_until and self._rng.random() < self._timed_rate:
                return {"reason": REASON_TIMED}
            return None

    def on_flush_failure(self, write_id: str, reason: str) -> FaultEvent:
        with self._lock:
            event = self.events.record_open(write_id, reason, time.monotonic())
            self._queue.append(event)
            self._cond.notify_all()
            return event

    # ------------------------------------------------------------------ state
    @property
    def degraded(self) -> bool:
        with self._lock:
            return bool(self._queue) or self._in_recovery is not None

    def active_event(self) -> FaultEvent | None:
        with self._lock:
            if self._queue:
                return self._queue[0]
            return self._in_recovery

    def recovered_events(self) -> list[FaultEvent]:
        with self._lock:
            return list(self._recovered_events)

    def all_events(self) -> list[FaultEvent]:
        return self.events.events()

    # ------------------------------------------------------- recovery control
    def pause_recovery(self) -> None:
        with self._lock:
            self._recovery_paused = True

    def resume_recovery(self) -> None:
        with self._lock:
            self._recovery_paused = False
            self._cond.notify_all()

    @property
    def recovery_paused(self) -> bool:
        with self._lock:
            return self._recovery_paused

    def wait_recovered(self, timeout: float = 5.0) -> bool:
        deadline = time.monotonic() + timeout
        with self._lock:
            while self._queue or self._in_recovery is not None or self._recovery_paused:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                self._cond.wait(timeout=min(remaining, 0.01))
            return True

    def wait_healthy(self, timeout: float = 5.0) -> bool:
        deadline = time.monotonic() + timeout
        with self._lock:
            while self._queue or self._in_recovery is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                self._cond.wait(timeout=min(remaining, 0.01))
            return True

    # ------------------------------------------------------------- background
    def _run(self) -> None:
        while True:
            with self._lock:
                while (
                    self._stopped
                    or (not self._queue)
                    or self._recovery_paused
                ):
                    if self._stopped:
                        return
                    self._cond.wait(timeout=0.005)
                event = self._queue.popleft()
                self._in_recovery = event
            try:
                self.repair_callback(event)
            except Exception:  # pragma: no cover - repair retries on next loop
                with self._lock:
                    self._in_recovery = None
                    self._queue.appendleft(event)
                time.sleep(0.002)
                continue
            with self._lock:
                self.events.record_recovery(event, time.monotonic())
                self._in_recovery = None
                self._recovered_events.append(event)
                self._cond.notify_all()

    def stop(self) -> None:
        with self._lock:
            self._stopped = True
            self._recovery_paused = False
            self._cond.notify_all()
        if self._thread.is_alive():
            self._thread.join(timeout=2.0)
