"""Takeover coordinator: the mode state machine from design section 4."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum

from .clock import Clock


class Phase(str, Enum):
    NORMAL = "NORMAL"
    PREPARING = "PREPARING"
    CATCHUP = "CATCHUP"
    FENCING = "FENCING"
    PROMOTING = "PROMOTING"
    CUTOVER = "CUTOVER"
    SERVING_NEW = "SERVING_NEW"
    STABLE = "STABLE"
    ROLLBACK = "ROLLBACK"


@dataclass
class PhaseTiming:
    name: str
    started_at: float
    ended_at: float | None = None

    @property
    def duration(self) -> float:
        if self.ended_at is None:
            return 0.0
        return self.ended_at - self.started_at


# P95 budget per design section 4.2.
DEFAULT_PHASE_SECONDS = {
    Phase.PREPARING: 0.80,
    Phase.CATCHUP: 0.60,
    # Pre-staged isolation + lease revoke; the long lease-TTL path is only
    # needed when the old primary is dead (unplanned failover).
    Phase.FENCING: 0.10,
    # Candidate pre-voted during PREPARING, so promotion is a local commit.
    Phase.PROMOTING: 0.05,
    # Freeze (0.10s) plus post-flip in-flight replay, all inside CUTOVER.
    Phase.CUTOVER: 0.55,
    Phase.SERVING_NEW: 0.50,
}


@dataclass
class Coordinator:
    clock: Clock
    phase: Phase = Phase.NORMAL
    epoch: int = 1
    timings: list[PhaseTiming] = field(default_factory=list)
    started_at: float | None = None
    completed_at: float | None = None
    # Hooks wired by the simulation engine.
    on_fence: callable = lambda: None
    on_freeze_start: callable = lambda: None
    on_promote: callable = lambda new_epoch: None
    on_route_flip: callable = lambda: None
    on_serving: callable = lambda: None
    on_stable: callable = lambda: None
    fail_after: Phase | None = None
    rolled_back: bool = False
    freeze_window: float = 0.10

    def start_takeover(self, phase_seconds: dict[Phase, float] | None = None) -> None:
        durations = dict(DEFAULT_PHASE_SECONDS)
        if phase_seconds:
            durations.update(phase_seconds)
        self.started_at = self.clock.now
        self._enter(Phase.PREPARING)
        self.clock.schedule(durations[Phase.PREPARING], lambda: self._after_prepare(durations))

    def _after_prepare(self, durations: dict[Phase, float]) -> None:
        if self.fail_after == Phase.PREPARING:
            self._rollback()
            return
        self._enter(Phase.CATCHUP)
        self.clock.schedule(durations[Phase.CATCHUP], lambda: self._after_catchup(durations))

    def _after_catchup(self, durations: dict[Phase, float]) -> None:
        self._enter(Phase.FENCING)
        self.on_fence()
        self.clock.schedule(durations[Phase.FENCING], lambda: self._after_fence(durations))

    def _after_fence(self, durations: dict[Phase, float]) -> None:
        self._enter(Phase.PROMOTING)
        self.epoch += 1
        self.on_promote(self.epoch)
        def promoted() -> None:
            self.on_freeze_start()
            self._after_promote(durations)

        self.clock.schedule(durations[Phase.PROMOTING], promoted)

    def _after_promote(self, durations: dict[Phase, float]) -> None:
        self._enter(Phase.CUTOVER)
        # Freeze window sits inside CUTOVER; route flips at its end.
        def flip() -> None:
            self.on_route_flip()
            self._after_freeze(durations)

        self.clock.schedule(self.freeze_window, flip)

    def _after_freeze(self, durations: dict[Phase, float]) -> None:
        remaining = max(0.0, durations[Phase.CUTOVER] - self.freeze_window)
        self.clock.schedule(remaining, lambda: self._after_cutover(durations))

    def _after_cutover(self, durations: dict[Phase, float]) -> None:
        self._enter(Phase.SERVING_NEW)
        self.on_serving()
        self.clock.schedule(durations[Phase.SERVING_NEW], self._after_serving)

    def _after_serving(self) -> None:
        self._enter(Phase.STABLE)
        self.completed_at = self.clock.now
        self.on_stable()

    def _rollback(self) -> None:
        self._enter(Phase.ROLLBACK)
        self.rolled_back = True
        self.completed_at = self.clock.now

    def _enter(self, phase: Phase) -> None:
        if self.timings and self.timings[-1].ended_at is None:
            self.timings[-1].ended_at = self.clock.now
        self.phase = phase
        self.timings.append(PhaseTiming(name=phase.value, started_at=self.clock.now))

    @property
    def total_duration(self) -> float:
        if self.completed_at is None or self.started_at is None:
            raise RuntimeError("takeover not complete")
        return self.completed_at - self.started_at

    def phase_duration(self, phase: Phase) -> float:
        for timing in self.timings:
            if timing.name == phase.value:
                return timing.duration
        raise KeyError(phase)

