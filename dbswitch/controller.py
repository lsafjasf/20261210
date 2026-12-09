"""The database switch-mode coordinator.

The coordinator moves three things through one state machine so they converge
together instead of being migrated by separate, racy steps:

* connections — the old pool drains idle connections and closes retired ones;
  the new pool is warmed before the flip and absorbs new traffic;
* transaction leases — in-flight leases drain on the old generation, and a
  lease whose release is not confirmed stays quarantined and blocks cutover;
* unfinished requests — requests that have not started a transaction wait in
  a bounded queue and are rebound to the new generation atomically at commit.

The state machine is:

    NORMAL_OLD -> PREPARING -> DRAINING -> COMMITTING -> STABLE_NEW
                       |           |            |
                       +-----------+------------+--> ROLLING_BACK -> STABLE_OLD

Every transition that can fail returns a ``SwitchReport`` with
``switched=False, recovered=True`` and leaves the old generation serving.
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from typing import Callable

from .connections import Connection, ConnectionPool
from .database import CommitFence, Database
from .leases import Lease, LeaseManager
from .types import (
    Phase,
    QueueTimeoutError,
    Receipt,
    RequestObservation,
    RequestState,
    SwitchError,
    SwitchLimits,
    SwitchReport,
)


@dataclass(slots=True)
class RequestRecord:
    call_id: int
    request_id: str
    arrival_at: float
    state: RequestState = RequestState.QUEUED
    queued_at: float | None = None
    committed_at: float | None = None
    generation: int | None = None
    attempts: int = 0
    migrated: bool = False


class DatabaseSwitcher:
    """Coordinates a safe old -> new database handoff."""

    def __init__(
        self,
        *,
        old: Database,
        new: Database,
        old_capacity: int = 32,
        new_capacity: int = 32,
        limits: SwitchLimits | None = None,
        clock: Callable[[], float] = time.monotonic,
        sleeper: Callable[[float], None] = time.sleep,
    ) -> None:
        if old.generation == new.generation:
            raise ValueError("old and new database generations must differ")
        self.old = old
        self.new = new
        self.limits = limits or SwitchLimits()
        self._clock = clock
        self._sleep = sleeper
        self._cond = threading.Condition(threading.RLock())
        self._phase = Phase.NORMAL_OLD
        self.leases = LeaseManager(on_change=self._notify)
        self.fence = CommitFence()
        self.old_pool = ConnectionPool(
            name="old", generation=old.generation, capacity=old_capacity
        )
        self.new_pool = ConnectionPool(
            name="new", generation=new.generation, capacity=new_capacity
        )
        self.old_pool.warm()
        self._next_call_id = 0
        self._pending: dict[int, RequestRecord] = {}
        self._requests_total = 0
        self._requests_failed = 0
        self._migrated_requests = 0
        self._max_queue_wait = 0.0
        self._observations: list[RequestObservation] = []
        self._last_report: SwitchReport | None = None

    @property
    def phase(self) -> Phase:
        with self._cond:
            return self._phase

    @property
    def current_generation(self) -> int:
        with self._cond:
            if self._phase in (
                Phase.NORMAL_OLD,
                Phase.PREPARING,
                Phase.ROLLING_BACK,
                Phase.STABLE_OLD,
            ):
                return self.old.generation
            return self.new.generation

    @property
    def request_failure_ratio(self) -> float:
        with self._cond:
            if self._requests_total == 0:
                return 0.0
            return self._requests_failed / self._requests_total

    @property
    def max_queue_wait(self) -> float:
        with self._cond:
            return self._max_queue_wait

    @property
    def last_report(self) -> SwitchReport | None:
        with self._cond:
            return self._last_report

    def observations(self) -> list[RequestObservation]:
        with self._cond:
            return list(self._observations)

    def snapshot(self) -> dict[str, object]:
        with self._cond:
            old_pool = self.old_pool.snapshot()
            new_pool = self.new_pool.snapshot()
            return {
                "phase": self._phase.value,
                "old_generation": self.old.generation,
                "new_generation": self.new.generation,
                "old_pool": old_pool,
                "new_pool": new_pool,
                "active_old_leases": self.leases.active_count(self.old.generation),
                "pending_requests": len(self._pending),
                "requests_total": self._requests_total,
                "requests_failed": self._requests_failed,
                "migrated_requests": self._migrated_requests,
                "max_queue_wait": self._max_queue_wait,
            }

    def _notify(self) -> None:
        with self._cond:
            self._cond.notify_all()

    def request(
        self,
        request_id: str,
        value: str,
        *,
        operation_delay: float = 0.0,
    ) -> Receipt:
        """Execute one idempotent request through the current route.

        Requests that arrive while the old pool is draining do not touch the
        old database. They wait in a bounded queue (at most
        ``max_queue_seconds``); at the atomic handoff the queued records are
        marked migrated and rebound to the new generation. On rollback the
        same waiters are released back to the old generation.
        """
        arrival = self._clock()
        with self._cond:
            self._next_call_id += 1
            record = RequestRecord(
                call_id=self._next_call_id,
                request_id=request_id,
                arrival_at=arrival,
            )
            self._requests_total += 1
            deadline: float | None = None
            database: Database | None = None
            connection: Connection | None = None
            lease: Lease | None = None
            epoch = 0
            now = arrival

            while True:
                phase = self._phase
                now = self._clock()
                if phase in (
                    Phase.NORMAL_OLD,
                    Phase.PREPARING,
                    Phase.ROLLING_BACK,
                    Phase.STABLE_OLD,
                ):
                    try:
                        connection = self.old_pool.acquire()
                    except SwitchError:
                        self._cond.wait(0.001)
                        continue
                    lease = self.leases.issue(
                        request_id=request_id,
                        generation=self.old.generation,
                        connection_id=connection.connection_id,
                    )
                    self.old_pool.bind(
                        connection.connection_id, lease.lease_id
                    )
                    database, epoch = self.old, self.old.epoch
                    break

                if phase in (Phase.DRAINING, Phase.COMMITTING):
                    if record.queued_at is None:
                        record.queued_at = now
                        record.state = RequestState.QUEUED
                        self._pending[record.call_id] = record
                        deadline = now + self.limits.max_queue_seconds
                    assert deadline is not None
                    if now >= deadline:
                        self._pending.pop(record.call_id, None)
                        self._requests_failed += 1
                        self._observations.append(
                            RequestObservation(
                                request_id=request_id,
                                arrival_at=arrival,
                                committed_at=now,
                                generation=self.old.generation,
                                queue_wait=now - (record.queued_at or now),
                                attempts=record.attempts,
                                migrated=False,
                            )
                        )
                        raise QueueTimeoutError(
                            f"request {request_id} exceeded the "
                            f"{self.limits.max_queue_seconds:.3f}s queue budget"
                        )
                    self._cond.wait(deadline - now)
                    continue

                if phase is Phase.STABLE_NEW:
                    try:
                        connection = self.new_pool.acquire()
                    except SwitchError:
                        self._cond.wait(0.001)
                        continue
                    lease = self.leases.issue(
                        request_id=request_id,
                        generation=self.new.generation,
                        connection_id=connection.connection_id,
                    )
                    self.new_pool.bind(
                        connection.connection_id, lease.lease_id
                    )
                    database, epoch = self.new, self.new.epoch
                    break

                raise SwitchError(f"no request route in phase {phase.value}")

            if record.queued_at is not None:
                wait = max(0.0, now - record.queued_at)
                self._max_queue_wait = max(self._max_queue_wait, wait)
                self._pending.pop(record.call_id, None)
            record.state = RequestState.RUNNING
            record.attempts += 1
            record.generation = database.generation
            assert (
                connection is not None
                and lease is not None
                and database is not None
            )

        committed = False
        receipt: Receipt | None = None
        try:
            if operation_delay > 0:
                self._sleep(operation_delay)
            receipt = self.fence.commit(
                database, request_id, value, epoch=epoch
            )
            committed = True
            return receipt
        finally:
            finished_at = self._clock()
            self._finish_lease(
                connection,
                lease,
                database,
                release_confirmed=committed,
            )
            with self._cond:
                if committed and receipt is not None:
                    record.state = RequestState.COMMITTED
                    record.committed_at = finished_at
                    record.generation = receipt.generation
                    queue_wait = (
                        max(
                            0.0,
                            finished_at - record.queued_at,
                        )
                        if record.queued_at is not None
                        else 0.0
                    )
                    self._observations.append(
                        RequestObservation(
                            request_id=request_id,
                            arrival_at=arrival,
                            committed_at=finished_at,
                            generation=receipt.generation,
                            queue_wait=queue_wait,
                            attempts=record.attempts,
                            migrated=record.migrated,
                        )
                    )
                else:
                    record.state = RequestState.FAILED
                    self._requests_failed += 1
                    self._observations.append(
                        RequestObservation(
                            request_id=request_id,
                            arrival_at=arrival,
                            committed_at=finished_at,
                            generation=record.generation
                            or self.old.generation,
                            queue_wait=0.0,
                            attempts=record.attempts,
                            migrated=record.migrated,
                        )
                    )
                self._cond.notify_all()

    def _finish_lease(
        self,
        connection: Connection,
        lease: Lease,
        database: Database,
        *,
        release_confirmed: bool,
    ) -> None:
        with self._cond:
            self.leases.begin_release(
                lease.lease_id, confirmed=release_confirmed
            )
            pool = (
                self.old_pool
                if database.generation == self.old.generation
                else self.new_pool
            )
            pool.release(
                connection.connection_id,
                release_confirmed=release_confirmed,
            )
            self._cond.notify_all()

    def confirm_release(self, lease_id: str) -> None:
        """Confirm an ambiguous release, freeing the quarantined lease."""
        with self._cond:
            lease = self.leases.get(lease_id)
            pool = (
                self.old_pool
                if lease.generation == self.old.generation
                else self.new_pool
            )
            if lease.state.value == "RELEASE_PENDING":
                pool.confirm_release(lease.connection_id)
            self.leases.confirm_release(lease_id)
            self._cond.notify_all()

    def switch(self) -> SwitchReport:
        """Run one online handoff and return a bounded-time report.

        The whole transition is driven under the coordinator condition; drain
        waits release the lock so finishing requests can complete and wake the
        drain. Any failed gate rolls the pools and route phase back to old and
        returns a recovered report instead of raising.
        """
        started = self._clock()
        with self._cond:
            if self._phase not in (Phase.NORMAL_OLD, Phase.STABLE_OLD):
                raise SwitchError(
                    "switch requires NORMAL_OLD or STABLE_OLD, current phase is "
                    f"{self._phase.value}"
                )
            old_generation = self.old.generation
            old_epoch = self.old.epoch
            self._phase = Phase.PREPARING
            self._cond.notify_all()

            try:
                self.new_pool.warm()
                if not self.new.probe():
                    return self._rollback_locked(
                        started, old_generation, "target health check failed"
                    )
            except Exception as exc:  # warmup/probe must never escape
                return self._rollback_locked(
                    started, old_generation, f"target warmup failed: {exc}"
                )

            self._phase = Phase.DRAINING
            self.old_pool.begin_drain()
            self._cond.notify_all()
            drain_deadline = min(
                started + self.limits.max_switch_seconds,
                self._clock() + self.limits.drain_timeout_seconds,
            )

            while self.leases.active_count(old_generation) > 0:
                remaining = drain_deadline - self._clock()
                if remaining <= 0:
                    return self._rollback_locked(
                        started,
                        old_generation,
                        "old lease drain timeout: an unconfirmed or long "
                        "transaction is still open",
                    )
                self._cond.wait(remaining)

            old_snapshot = self.old_pool.snapshot()
            if old_snapshot.in_use or old_snapshot.release_pending:
                return self._rollback_locked(
                    started,
                    old_generation,
                    "old connections are not released cleanly",
                )

            self._phase = Phase.COMMITTING
            self._cond.notify_all()
            self.old.fence()
            try:
                self.new.activate(old_epoch + 1)
            except Exception as exc:
                self.old.resume()
                return self._rollback_locked(
                    started, old_generation, f"target activation failed: {exc}"
                )

            migrated_requests = 0
            for pending in self._pending.values():
                pending.migrated = True
                migrated_requests += 1
            self._migrated_requests += migrated_requests
            self.leases.migrate_released(
                old_generation, self.new.generation
            )

            self._phase = Phase.STABLE_NEW
            self.old_pool.retire_idle()
            self._cond.notify_all()

            elapsed = self._clock() - started
            if elapsed > self.limits.max_switch_seconds:
                raise SwitchError(
                    f"switch exceeded {self.limits.max_switch_seconds}s budget: "
                    f"{elapsed:.3f}s"
                )
            report = SwitchReport(
                switched=True,
                recovered=False,
                elapsed_seconds=elapsed,
                old_generation=old_generation,
                new_generation=self.new.generation,
                old_connections_retired=self.old_pool.snapshot().closed,
                new_connections_ready=self.new_pool.snapshot().ready,
                leases_released=self.leases.released_count(old_generation),
                leases_migrated=self.leases.migrated_total,
                requests_migrated=migrated_requests,
                max_queue_wait=self._max_queue_wait,
            )
            self._last_report = report
            return report

    def _rollback_locked(
        self,
        started: float,
        old_generation: int,
        reason: str,
    ) -> SwitchReport:
        """Return the cluster to NORMAL_OLD service after a failed handoff."""
        self._phase = Phase.ROLLING_BACK
        self.old.resume()
        self.old_pool.resume()
        self._phase = Phase.STABLE_OLD
        self._cond.notify_all()
        elapsed = self._clock() - started
        report = SwitchReport(
            switched=False,
            recovered=True,
            elapsed_seconds=elapsed,
            old_generation=old_generation,
            new_generation=self.new.generation,
            old_connections_retired=0,
            new_connections_ready=self.new_pool.snapshot().ready,
            leases_released=self.leases.released_count(old_generation),
            leases_migrated=self.leases.migrated_total,
            requests_migrated=0,
            max_queue_wait=self._max_queue_wait,
            failure_reason=reason,
        )
        self._last_report = report
        return report
