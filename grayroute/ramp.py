"""Rate-limited rollout weight changes with a deterministic completion bound."""

from __future__ import annotations

import math
import time
from dataclasses import dataclass

from .model import BUCKETS, RolloutSnapshot
from .store import SnapshotStore


@dataclass(frozen=True)
class RampPolicy:
    """At most one upward step of ``step_bps`` every ``interval_s``.

    ``RampPolicy(step_bps=1000, interval_s=3600)`` is the 10-percentage-point
    per-hour preset.  Smaller steps or longer intervals reduce the rate further;
    downward safety rollbacks are intentionally immediate and are not delayed.
    """

    step_bps: int = 1_000
    interval_s: float = 3_600.0

    def __post_init__(self) -> None:
        if not 1 <= self.step_bps <= BUCKETS:
            raise ValueError("step_bps must be in [1, 10000]")
        if self.interval_s <= 0:
            raise ValueError("interval_s must be positive")

    @property
    def upward_bps_per_hour(self) -> float:
        return self.step_bps / self.interval_s * 3_600.0


RAMP_10PCT_PER_HOUR = RampPolicy(step_bps=1_000, interval_s=3_600.0)


class RolloutRamp:
    """Move the published canary weight toward a target at the policy rate."""

    def __init__(
        self,
        store: SnapshotStore,
        policy: RampPolicy = RAMP_10PCT_PER_HOUR,
        *,
        clock=time.monotonic,
    ) -> None:
        self._store = store
        self._policy = policy
        self._clock = clock
        current = store.load()
        self._target_bps = current.canary_bps
        self._next_up_at = clock() + policy.interval_s

    @property
    def target_bps(self) -> int:
        return self._target_bps

    @property
    def policy(self) -> RampPolicy:
        return self._policy

    def set_target(self, canary_bps: int) -> None:
        if not 0 <= canary_bps <= BUCKETS:
            raise ValueError("target must be in [0, 10000]")
        self._target_bps = canary_bps

    def completion_time_s(self) -> float:
        """Upper bound from now until the currently published weight is at target."""
        current = self._store.load().canary_bps
        if self._target_bps <= current:
            return 0.0
        steps = math.ceil((self._target_bps - current) / self._policy.step_bps)
        return steps * self._policy.interval_s

    def advance(self, now: float | None = None) -> RolloutSnapshot:
        """Publish at most one upward step, or an immediate downward rollback."""
        now = self._clock() if now is None else now
        current = self._store.load()

        if self._target_bps < current.canary_bps:
            rolled_back = current.with_weight(self._target_bps)
            self._store.publish(rolled_back)
            return rolled_back

        if self._target_bps == current.canary_bps:
            return current
        if now < self._next_up_at:
            return current

        next_weight = min(
            current.canary_bps + self._policy.step_bps, self._target_bps
        )
        advanced = current.with_weight(next_weight)
        self._store.publish(advanced)
        self._next_up_at = now + self._policy.interval_s
        return advanced

    def advance_until_stable(
        self, now: float | None = None, *, max_steps: int = 10_000
    ) -> RolloutSnapshot:
        """Simulate one scheduler tick per interval until the target is reached."""
        now = self._clock() if now is None else now
        snapshot = self._store.load()
        if snapshot.canary_bps < self._target_bps:
            now = max(now, self._next_up_at)
        for _ in range(max_steps):
            if snapshot.canary_bps == self._target_bps:
                return snapshot
            snapshot = self.advance(now)
            if snapshot.canary_bps == self._target_bps:
                return snapshot
            now += self._policy.interval_s
        raise RuntimeError("ramp did not stabilize within max_steps")
