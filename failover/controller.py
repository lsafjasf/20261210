from __future__ import annotations

import time
from typing import Callable, Protocol

from .authority import WriteAuthority
from .models import (
    FailoverConfig,
    FailoverResult,
    FailoverState,
    NoSafeWindow,
    ReplicaProbe,
    SafeWindow,
)
from .planner import SafeWindowPlanner


class MonotonicClock(Protocol):
    def now(self) -> float: ...


class Sleeper(Protocol):
    def sleep(self, seconds: float) -> None: ...


class SystemClock:
    def now(self) -> float:
        return time.monotonic()


class SystemSleeper:
    def sleep(self, seconds: float) -> None:
        if seconds > 0:
            time.sleep(seconds)


Probe = Callable[[str], ReplicaProbe]


class FailoverController:
    """Fail closed until the standby has applied every acknowledged write."""

    def __init__(
        self,
        authority: WriteAuthority,
        probe: Probe,
        config: FailoverConfig | None = None,
        clock: MonotonicClock | None = None,
        sleeper: Sleeper | None = None,
    ) -> None:
        self._authority = authority
        self._probe = probe
        self._config = config or FailoverConfig()
        self._planner = SafeWindowPlanner(self._config)
        self._clock = clock or SystemClock()
        self._sleeper = sleeper or SystemSleeper()
        self._state = FailoverState.HEALTHY

    @property
    def state(self) -> FailoverState:
        return self._state

    def takeover(self, standby_id: str) -> FailoverResult:
        started_at = self._clock.now()
        snapshot = self._authority.freeze_and_capture()
        freeze_at = self._clock.now()
        self._state = FailoverState.WRITE_FROZEN

        initial_probe = self._probe(standby_id)
        try:
            window = self._planner.plan(
                initial_probe,
                snapshot.target_lsn,
                freeze_at,
                started_at,
            )
        except NoSafeWindow as exc:
            self._authority.abort()
            self._state = FailoverState.ABORTED
            return self._abort_result(
                snapshot.epoch,
                snapshot.target_lsn,
                initial_probe,
                started_at,
                freeze_at,
                str(exc),
            )

        self._state = FailoverState.CATCHING_UP
        probe = initial_probe
        while probe.applied_lsn < snapshot.target_lsn:
            now = self._clock.now()
            if now >= window.write_deadline_at_s:
                self._authority.abort()
                self._state = FailoverState.ABORTED
                return self._abort_result(
                    snapshot.epoch,
                    snapshot.target_lsn,
                    probe,
                    started_at,
                    freeze_at,
                    "standby did not catch up within the write rejection window",
                    window=window,
                )
            if not probe.healthy:
                self._authority.abort()
                self._state = FailoverState.ABORTED
                return self._abort_result(
                    snapshot.epoch,
                    snapshot.target_lsn,
                    probe,
                    started_at,
                    freeze_at,
                    "standby replication became unhealthy during catch-up",
                    window=window,
                )
            self._sleep_until(
                min(
                    now + self._config.poll_interval_s,
                    window.write_deadline_at_s,
                )
            )
            probe = self._probe(standby_id)

        now = self._clock.now()
        if now >= window.write_deadline_at_s:
            self._authority.abort()
            self._state = FailoverState.ABORTED
            return self._abort_result(
                snapshot.epoch,
                snapshot.target_lsn,
                probe,
                started_at,
                freeze_at,
                "promotion would exceed the write rejection window",
                window=window,
            )
        if now >= window.takeover_deadline_at_s:
            self._authority.abort()
            self._state = FailoverState.ABORTED
            return self._abort_result(
                snapshot.epoch,
                snapshot.target_lsn,
                probe,
                started_at,
                freeze_at,
                "promotion would exceed the takeover deadline",
                window=window,
            )

        self._authority.promote(standby_id, snapshot.epoch)
        promoted_at = self._clock.now()
        self._state = FailoverState.PROMOTED

        while probe.read_p99_ms > self._config.read_p99_budget_ms:
            now = self._clock.now()
            if now >= window.takeover_deadline_at_s:
                finished_at = self._clock.now()
                return self._promoted_result(
                    success=False,
                    reason=(
                        f"read p99 {probe.read_p99_ms:.1f}ms remained above "
                        f"{self._config.read_p99_budget_ms:.1f}ms"
                    ),
                    epoch=snapshot.epoch,
                    target_lsn=snapshot.target_lsn,
                    probe=probe,
                    initial_probe=initial_probe,
                    started_at=started_at,
                    freeze_at=freeze_at,
                    promoted_at=promoted_at,
                    finished_at=finished_at,
                    window=window,
                )
            self._sleep_until(
                min(
                    now + self._config.poll_interval_s,
                    window.takeover_deadline_at_s,
                )
            )
            probe = self._probe(standby_id)

        finished_at = self._clock.now()
        self._state = FailoverState.COMPLETE
        return self._promoted_result(
            success=True,
            reason="standby caught up and was promoted",
            epoch=snapshot.epoch,
            target_lsn=snapshot.target_lsn,
            probe=probe,
            initial_probe=initial_probe,
            started_at=started_at,
            freeze_at=freeze_at,
            promoted_at=promoted_at,
            finished_at=finished_at,
            window=window,
        )

    def _sleep_until(self, target_s: float) -> None:
        delay = max(0.0, target_s - self._clock.now())
        if delay:
            self._sleeper.sleep(delay)

    def _abort_result(
        self,
        epoch: int,
        target_lsn: int,
        probe: ReplicaProbe,
        started_at: float,
        freeze_at: float,
        reason: str,
        window: SafeWindow | None = None,
    ) -> FailoverResult:
        finished_at = self._clock.now()
        return FailoverResult(
            success=False,
            state=FailoverState.ABORTED,
            reason=reason,
            epoch=epoch,
            target_lsn=target_lsn,
            standby_applied_lsn=probe.applied_lsn,
            standby_received_lsn=probe.received_lsn,
            initial_lag_lsn=max(0, target_lsn - probe.applied_lsn),
            safe_window=window,
            started_at_s=started_at,
            finished_at_s=finished_at,
            duration_s=max(0.0, finished_at - started_at),
            write_rejection_s=max(0.0, finished_at - freeze_at),
            read_p99_ms=probe.read_p99_ms if probe.healthy else None,
            lost_acknowledged_writes=0,
            dual_primary_writes=self._authority.successful_stale_writes,
            blocked_stale_writes=self._authority.blocked_stale_writes,
        )

    def _promoted_result(
        self,
        success: bool,
        reason: str,
        epoch: int,
        target_lsn: int,
        probe: ReplicaProbe,
        initial_probe: ReplicaProbe,
        started_at: float,
        freeze_at: float,
        promoted_at: float,
        finished_at: float,
        window: SafeWindow,
    ) -> FailoverResult:
        return FailoverResult(
            success=success,
            state=self._state,
            reason=reason,
            epoch=epoch,
            target_lsn=target_lsn,
            standby_applied_lsn=probe.applied_lsn,
            standby_received_lsn=probe.received_lsn,
            initial_lag_lsn=max(
                0, target_lsn - initial_probe.applied_lsn
            ),
            safe_window=window,
            started_at_s=started_at,
            finished_at_s=finished_at,
            duration_s=max(0.0, finished_at - started_at),
            write_rejection_s=max(0.0, promoted_at - freeze_at),
            read_p99_ms=probe.read_p99_ms,
            lost_acknowledged_writes=max(0, target_lsn - probe.applied_lsn),
            dual_primary_writes=self._authority.successful_stale_writes,
            blocked_stale_writes=self._authority.blocked_stale_writes,
        )
