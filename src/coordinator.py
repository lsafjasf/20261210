"""Takeover coordinator: hands write ownership from legacy group to new store."""

from __future__ import annotations

import enum
import threading

from .old_group import LegacyGroup, LegacyState
from .position_store import Position, PositionStore


class Phase(enum.Enum):
    LEGACY_ACTIVE = "legacy_active"
    SEALED = "sealed"
    TAKEN_OVER = "taken_over"
    DONE = "done"


class TakeoverCoordinator:
    """Drives SNAPSHOT -> SEAL -> INIT -> SWITCH -> DRAIN -> DONE.

    At any instant exactly one store may accept commits for the
    (group, partition) pair, so old and new never advance diverging
    positions concurrently.
    """

    def __init__(self, group: str, partition: int, legacy: LegacyGroup, store: PositionStore):
        self.group = group
        self.partition = partition
        self.legacy = legacy
        self.store = store
        self._phase = Phase.LEGACY_ACTIVE
        self._epoch = legacy.epoch
        self._lock = threading.Lock()

    @property
    def phase(self) -> Phase:
        with self._lock:
            if self._phase is Phase.TAKEN_OVER and self.legacy.state is LegacyState.EXPIRED:
                self._phase = Phase.DONE
            return self._phase

    @property
    def epoch(self) -> int:
        with self._lock:
            return self._epoch

    def takeover(self) -> Position:
        """Atomic handoff: snapshot, seal, initialise the new store."""
        with self._lock:
            if self._phase is not Phase.LEGACY_ACTIVE:
                raise RuntimeError(f"cannot take over from phase {self._phase}")
            offset, old_epoch = self.legacy.snapshot(self.partition)
            self.legacy.seal()
            self._epoch = old_epoch + 1
            position = self.store.init_from_legacy(
                self.group, self.partition, offset, self._epoch
            )
            self._phase = Phase.TAKEN_OVER
            return position

    def rollback(self) -> int:
        """Reverse handoff: fence the new store, reactivate legacy."""
        with self._lock:
            if self._phase is not Phase.TAKEN_OVER:
                raise RuntimeError(f"cannot roll back from phase {self._phase}")
            current = self.store.query(self.group, self.partition)
            if current is None:
                raise RuntimeError("no position in new store")
            self.store.fence(self.group, self.partition)
            self._epoch = self.legacy.reactivate(self.partition, current.offset)
            self._phase = Phase.LEGACY_ACTIVE
            return self._epoch

    def commit(self, new_offset: int, consumed: int, expected: int | None = None) -> Position:
        """Route a commit to the single active writer."""
        with self._lock:
            phase = self._phase
        if phase is Phase.LEGACY_ACTIVE:
            self.legacy.commit(self.partition, new_offset)
            return Position(new_offset, self.legacy.epoch, "legacy")
        if phase in (Phase.TAKEN_OVER, Phase.DONE):
            if expected is None:
                current = self.store.query(self.group, self.partition)
                expected = current.offset if current else 0
            pos = self.store.commit(
                self.group, self.partition, self.epoch, expected, new_offset, consumed
            )
            return Position(pos.offset, pos.epoch, "new-store")
        raise RuntimeError(f"no writer available in phase {phase}")

    def query(self) -> Position:
        with self._lock:
            phase = self._phase
        if phase is Phase.LEGACY_ACTIVE:
            offset, epoch = self.legacy.snapshot(self.partition)
            return Position(offset, epoch, "legacy")
        position = self.store.query(self.group, self.partition)
        if position is None:
            raise RuntimeError("no position in new store")
        return position
