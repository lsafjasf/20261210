"""Thread-safe, versioned snapshot publication."""

from __future__ import annotations

import threading

from .model import RolloutSnapshot


class SnapshotStore:
    """Publish immutable snapshots with monotonically increasing generations.

    A reader either sees the complete old snapshot or the complete new one.
    There is deliberately no API for publishing database and message weights
    separately, so the two traffic classes cannot drift apart.
    """

    def __init__(self, initial: RolloutSnapshot) -> None:
        self._snapshot = initial
        self._condition = threading.Condition(threading.Lock())

    def load(self) -> RolloutSnapshot:
        with self._condition:
            return self._snapshot

    def publish(self, snapshot: RolloutSnapshot) -> None:
        with self._condition:
            if snapshot.generation <= self._snapshot.generation:
                raise ValueError(
                    f"generation must advance: {snapshot.generation} <= "
                    f"{self._snapshot.generation}"
                )
            self._snapshot = snapshot
            self._condition.notify_all()

    def wait_for_generation(
        self, generation: int, timeout_s: float
    ) -> RolloutSnapshot:
        with self._condition:
            if not self._condition.wait_for(
                lambda: self._snapshot.generation >= generation, timeout=timeout_s
            ):
                raise TimeoutError(
                    f"generation {generation} not observed within {timeout_s:.3f}s"
                )
            return self._snapshot
