"""Group coordinator implementing cooperative, incremental rebalancing.

Protocol per membership change:
  1. Coordinator bumps the generation and computes a sticky assignment,
     deriving the per-member revocation/grant delta.
  2. Members learn the delta via join/heartbeat, stop revoked partitions and
     persist their offsets, then acknowledge.
  3. Once every member participating in the generation acknowledges, the
     generation finalizes: member epochs advance and grants start.

A stale member epoch is fenced on heartbeat and on every offset commit, so a
zombie consumer cannot overwrite another owner's position.
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field

from .assignor import cooperative_sticky_assignment, migration_plan
from .broker import FencedError


@dataclass
class JoinResponse:
    generation: int
    member_epoch: int
    assignment: set[int]
    generation_started_at: float


@dataclass
class HeartbeatResponse:
    generation: int
    member_epoch: int
    rebalancing: bool
    revocations: set[int]
    assignment: set[int]


@dataclass
class _Member:
    member_id: str
    last_heartbeat: float
    state: str = "rebalancing"
    epoch: int = 0
    assignment: set[int] = field(default_factory=set)
    acked_generation: int = -1
    leaving: bool = False


@dataclass
class GenerationEvent:
    generation: int
    reason: str
    started_at: float
    finalized_at: float | None = None
    revocations: dict[str, set[int]] = field(default_factory=dict)
    grants: dict[str, set[int]] = field(default_factory=dict)
    assignment: dict[str, set[int]] = field(default_factory=dict)

    @property
    def duration_seconds(self) -> float | None:
        if self.finalized_at is None:
            return None
        return self.finalized_at - self.started_at

    @property
    def moved_partitions(self) -> set[int]:
        moved: set[int] = set()
        for partitions in self.revocations.values():
            moved |= partitions
        return moved


class GroupCoordinator:
    def __init__(
        self,
        broker,
        metrics,
        session_timeout: float = 1.0,
        rebalance_timeout: float = 5.0,
        reap_interval: float = 0.02,
    ):
        self.broker = broker
        self.metrics = metrics
        self.session_timeout = session_timeout
        self.rebalance_timeout = rebalance_timeout
        self.reap_interval = reap_interval

        self._lock = threading.RLock()
        self._cond = threading.Condition(self._lock)
        self._barrier_phase = "idle"  # idle | collecting | settled
        self._members: dict[str, _Member] = {}
        self._fence_version: dict[str, int] = {}
        self._generation = -1
        self._event: GenerationEvent | None = None
        self._deadline: float | None = None
        self._join_pending: set[str] = set()
        self._watchdog_generation: int | None = None
        self._watchdog: threading.Timer | None = None
        self._stopped = False
        self._reaper = threading.Thread(
            target=self._reap_loop, name="group-reaper", daemon=True
        )
        self._reaper.start()

    def _now(self) -> float:
        return time.monotonic()

    def generation(self) -> int:
        with self._lock:
            return self._generation

    def active_assignment(self) -> dict[str, set[int]]:
        with self._lock:
            if self._event is None:
                return {}
            return {m: set(ps) for m, ps in self._event.assignment.items()}

    def history(self) -> list[GenerationEvent]:
        with self._lock:
            return list(self.metrics.rebalance_events)

    def _start_rebalance(self, reason: str) -> None:
        with self._lock:
            self._generation += 1
            generation = self._generation
            targets = [
                m for m in self._members if not self._members[m].leaving
            ]
            previous = {
                m: set(self._members[m].assignment) for m in self._members
            }
            new_assignment = cooperative_sticky_assignment(
                targets,
                list(self.broker.partitions.keys()),
                previous,
                leaving={
                    m for m, info in self._members.items() if info.leaving
                },
            )
            revocations, grants = migration_plan(previous, new_assignment)
            self._event = GenerationEvent(
                generation=generation,
                reason=reason,
                started_at=self._now(),
                revocations=revocations,
                grants=grants,
                assignment=new_assignment,
            )
            self._deadline = self._now() + self.rebalance_timeout
            self._arm_watchdog(generation)
            for member in self._members.values():
                self._fence_version[member.member_id] = generation
                member.state = "rebalancing"
                member.acked_generation = -1
            self.metrics.rebalance_started(self._event)
            self._cond.notify_all()

    def _arm_watchdog(self, generation: int) -> None:
        if self._watchdog is not None:
            self._watchdog.cancel()
        self._watchdog_generation = generation
        self._watchdog = threading.Timer(
            self.rebalance_timeout, self._watchdog_fire, args=(generation,)
        )
        self._watchdog.daemon = True
        self._watchdog.start()

    def _watchdog_fire(self, generation: int) -> None:
        with self._lock:
            if (
                self._stopped
                or self._event is None
                or self._event.generation != generation
                or self._event.finalized_at is not None
            ):
                return
            # ACK deadline elapsed: drop unresponsive members and settle.
            self._try_finalize()

    def _participating_members(self, generation: int) -> list[str]:
        now = self._now()
        return [
            member_id
            for member_id, info in self._members.items()
            if self._fence_version.get(member_id) == generation
            and member_id in self._event.assignment
            and member_id not in self._join_pending
            and not info.leaving
            and now - info.last_heartbeat <= self.session_timeout
            and info.acked_generation != generation
        ]

    def _try_finalize(self) -> bool:
        with self._lock:
            if self._event is None or self._event.finalized_at is not None:
                return False
            generation = self._event.generation
            pending = self._participating_members(generation)
            timed_out = (
                self._deadline is not None and self._now() > self._deadline
            )
            if pending and not timed_out:
                return False

            for member_id in pending:
                # Unreachable member: treat as crashed and drop its grants.
                self._fence_version.pop(member_id, None)
                info = self._members.pop(member_id, None)
                if info is None:
                    continue
                for partition in info.assignment:
                    self.metrics.partition_revoked(
                        partition, member_id, generation, "timeout"
                    )

            for member_id, partitions in self._event.assignment.items():
                info = self._members.get(member_id)
                if info is None:
                    continue
                for partition in self._event.revocations.get(member_id, set()):
                    self.metrics.partition_revoked(
                        partition, member_id, generation, "cooperative"
                    )
                for partition in self._event.grants.get(member_id, set()):
                    self.metrics.partition_granted(
                        partition, member_id, generation
                    )
                info.assignment = set(partitions)
                info.epoch = generation
                info.acked_generation = generation
                info.state = "active"

            self._event.finalized_at = self._now()
            self.metrics.rebalance_finalized(self._event)
            self._join_pending.clear()
            if self._watchdog is not None:
                self._watchdog.cancel()
                self._watchdog = None
            self._watchdog_generation = None
            self._cond.notify_all()
            return True

    # ------------------------------------------------------------------ join
    def join(self, member_id: str, timeout: float = 10.0) -> JoinResponse:
        with self._lock:
            now = self._now()
            member = self._members.get(member_id)
            if member is None:
                member = _Member(member_id=member_id, last_heartbeat=now)
                self._members[member_id] = member
            member.last_heartbeat = now

            if self._member_ready_now(member_id):
                return self._join_response(member_id)

            if self._barrier_phase == "collecting":
                # Follower: register in the leader's open batch and wait.
                self._join_pending.add(member_id)
                while not self._member_ready_now(member_id):
                    self._cond.wait(timeout=0.02)
                return self._join_response(member_id)

            # Leader: open a collection window for sibling joiners.
            self._barrier_phase = "collecting"
            self._join_pending.add(member_id)
            window_end = self._now() + 0.02
            while self._now() < window_end:
                self._cond.wait(timeout=window_end - self._now())

            for mid, info in self._members.items():
                if info.state != "active":
                    self._join_pending.add(mid)
            self._start_rebalance("member-join")
            active_owners = [
                m
                for m, info in self._members.items()
                if info.state == "active" and m not in self._join_pending
            ]
            if not active_owners:
                # Cold start / no live owner: settle without ACK.
                self._try_finalize()
            self._barrier_phase = "settled"
            self._cond.notify_all()

            deadline = now + timeout
            while not self._member_ready(member_id, deadline):
                self._cond.wait(timeout=max(0.0, deadline - self._now()))
            response = self._join_response(member_id)
            self._barrier_phase = "idle"
            self._cond.notify_all()
            return response

    def _join_response(self, member_id: str) -> JoinResponse:
        info = self._members[member_id]
        return JoinResponse(
            generation=self._event.generation,
            member_epoch=info.epoch,
            assignment=set(info.assignment),
            generation_started_at=self._event.started_at,
        )

    def _member_ready_now(self, member_id: str) -> bool:
        if self._event is None:
            return False
        info = self._members.get(member_id)
        if info is None:
            return False
        return (
            info.state == "active" and info.epoch == self._event.generation
        )

    def _member_ready(self, member_id: str, deadline: float) -> bool:
        if self._event is None:
            return False
        if self._now() > deadline:
            raise TimeoutError(f"join timed out for {member_id}")
        info = self._members.get(member_id)
        if info is None:
            return False
        return (
            info.state == "active" and info.epoch == self._event.generation
        )

    # ------------------------------------------------------------- heartbeat
    def heartbeat(
        self,
        member_id: str,
        member_epoch: int,
    ) -> HeartbeatResponse:
        with self._lock:
            info = self._members.get(member_id)
            if info is None or info.epoch != member_epoch:
                raise FencedError(member_id)
            info.last_heartbeat = self._now()
            event = self._event
            assert event is not None
            return HeartbeatResponse(
                generation=event.generation,
                member_epoch=event.generation,
                rebalancing=info.state == "rebalancing",
                revocations=set(event.revocations.get(member_id, set())),
                assignment=set(event.assignment.get(member_id, set())),
            )

    def revocation_complete(
        self,
        member_id: str,
        member_epoch: int,
    ) -> None:
        """Acknowledge that revoked partitions were stopped and flushed."""
        with self._lock:
            info = self._members.get(member_id)
            if info is None or info.epoch != member_epoch:
                raise FencedError(member_id)
            if self._event is None:
                return
            info.acked_generation = self._event.generation
            self._cond.notify_all()
            self._try_finalize()

    def wait_finalized(self, member_id: str, timeout: float = 10.0) -> int:
        """Block until the in-flight generation finalizes; return new epoch."""
        with self._lock:
            deadline = self._now() + timeout
            while self._event is not None and self._event.finalized_at is None:
                remaining = deadline - self._now()
                if remaining <= 0:
                    raise TimeoutError("rebalance did not finalize in time")
                self._cond.wait(timeout=remaining)
            info = self._members.get(member_id)
            if info is None:
                raise FencedError(member_id)
            return info.epoch

    # ------------------------------------------------------------------ leave
    def leave(
        self,
        member_id: str,
        member_epoch: int,
        timeout: float = 10.0,
    ) -> None:
        with self._lock:
            info = self._members.get(member_id)
            if info is None or info.epoch != member_epoch:
                raise FencedError(member_id)
            info.leaving = True
            info.last_heartbeat = self._now()
            deadline = self._now() + timeout
            self._start_rebalance("member-leave")
            event = self._event
            self._try_finalize()
            while event.finalized_at is None:
                if self._now() > deadline:
                    break
                self._cond.wait(timeout=max(0.0, deadline - self._now()))
            self._members.pop(member_id, None)
            self._fence_version.pop(member_id, None)
            self._cond.notify_all()

    # ----------------------------------------------------------------- commit
    def mark_failed(self, member_id: str) -> None:
        """Hard-failure signal: remove immediately without offset flush.

        Unlike ``leave`` there is no graceful hand-off; in-flight processed
        but uncommitted records are redelivered from the last commit, which
        is the source of the bounded duplicate rate.
        """
        with self._lock:
            info = self._members.pop(member_id, None)
            self._fence_version.pop(member_id, None)
            self._join_pending.discard(member_id)
            if info is None:
                return
            for partition in info.assignment:
                self.metrics.partition_revoked(
                    partition, member_id, self._generation, "crash"
                )
            self._start_rebalance("member-crash")
            self._try_finalize()

    # ----------------------------------------------------------------- commit
    def commit_offset(
        self,
        member_id: str,
        member_epoch: int,
        partition: int,
        offset: int,
    ) -> None:
        """Fenced offset commit: only the current owner may persist position."""
        with self._lock:
            info = self._members.get(member_id)
            if info is None or info.epoch != member_epoch:
                raise FencedError(member_id)
            if partition not in info.assignment:
                raise FencedError(
                    f"{member_id} does not own partition {partition}"
                )
            self.broker.commit(partition, offset)
            self.metrics.position_committed(member_id, partition, offset)

    # ------------------------------------------------------------------ reaper
    def _reap_loop(self) -> None:
        while True:
            with self._lock:
                if self._stopped:
                    return
                expired = [
                    member_id
                    for member_id, info in self._members.items()
                    if (
                        self._fence_version.get(member_id) == self._generation
                        and self._now() - info.last_heartbeat
                        > self.session_timeout
                    )
                ]
                for member_id in expired:
                    info = self._members.pop(member_id)
                    self._fence_version.pop(member_id, None)
                    for partition in info.assignment:
                        self.metrics.partition_revoked(
                            partition, member_id, self._generation, "crash"
                        )
                if expired:
                    self._start_rebalance("member-crash")
                    self._try_finalize()
                if (
                    self._event is not None
                    and self._event.finalized_at is None
                    and self._deadline is not None
                    and self._now() > self._deadline
                ):
                    self._try_finalize()
            time.sleep(self.reap_interval)

    def stop(self) -> None:
        with self._lock:
            self._stopped = True
            if self._watchdog is not None:
                self._watchdog.cancel()
            self._cond.notify_all()
