"""Multi-stage group processing with safe re-entry at every boundary."""

from __future__ import annotations

import hashlib
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Iterable, Optional, Sequence

from .checkpoint import CheckpointError, CheckpointStore
from .sink import EffectRecord


class CancelRequested(RuntimeError):
    """Raised at a safe stage boundary after cooperative cancellation."""


class RecoveryBudgetExceeded(RuntimeError):
    """Raised when recovery/processing exceeds the configured time budget."""


class SimulatedPowerLoss(RuntimeError):
    """In-process stand-in for an immediate process/power failure."""


class CancelToken:
    """Thread-safe cooperative cancellation signal."""

    def __init__(self) -> None:
        self._event = threading.Event()

    def cancel(self) -> None:
        self._event.set()

    @property
    def cancelled(self) -> bool:
        return self._event.is_set()

    def wait(self, timeout: Optional[float] = None) -> bool:
        return self._event.wait(timeout)


@dataclass(frozen=True)
class GroupDefinition:
    group_id: int
    position: int
    payload: bytes = b""
    items: tuple[Any, ...] = ()
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass
class StageContext:
    group: GroupDefinition
    stage_index: int
    store: CheckpointStore
    sink: Any = None
    state: dict[str, Any] = field(default_factory=dict)
    deadline: Optional[float] = None
    cancel_token: Optional[CancelToken] = None
    clock: Callable[[], float] = time.monotonic

    def check_cancel(self) -> None:
        if self.cancel_token is not None and self.cancel_token.cancelled:
            raise CancelRequested(
                f"cancellation requested during group {self.group.group_id} "
                f"stage {self.stage_index}"
            )

    def check_deadline(self) -> None:
        if self.deadline is not None and self.clock() >= self.deadline:
            raise RecoveryBudgetExceeded(
                f"recovery deadline reached during group {self.group.group_id} "
                f"stage {self.stage_index}"
            )


@dataclass(frozen=True)
class StageOutcome:
    digest: str = ""
    effects: tuple[EffectRecord, ...] = ()
    updates: dict[str, Any] = field(default_factory=dict)


StageFunction = Callable[[StageContext], StageOutcome]
EventHook = Callable[[str, dict[str, Any]], None]


@dataclass
class RecoveryReport:
    started_at: float = 0.0
    elapsed_seconds: float = 0.0
    groups_seen: int = 0
    groups_completed: int = 0
    stages_completed: int = 0
    effects_dispatched: int = 0
    effects_applied: int = 0
    committed_group_id: int = 0
    committed_position: int = 0
    resumed_group_id: Optional[int] = None
    resumed_stage_cursor: int = 0
    cancelled: bool = False
    cancellation_reason: str = ""
    events: list[dict[str, Any]] = field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        return {
            "elapsed_seconds": self.elapsed_seconds,
            "groups_seen": self.groups_seen,
            "groups_completed": self.groups_completed,
            "stages_completed": self.stages_completed,
            "effects_dispatched": self.effects_dispatched,
            "effects_applied": self.effects_applied,
            "committed_group_id": self.committed_group_id,
            "committed_position": self.committed_position,
            "resumed_group_id": self.resumed_group_id,
            "resumed_stage_cursor": self.resumed_stage_cursor,
            "cancelled": self.cancelled,
            "cancellation_reason": self.cancellation_reason,
        }


class GroupProcessor:
    """Run ordered stages with stage checkpoints and one cursor commit."""

    def __init__(
        self,
        store: CheckpointStore,
        stages: Sequence[StageFunction],
        *,
        sink: Any = None,
        groups: Optional[Sequence[GroupDefinition]] = None,
        group_loader: Optional[Callable[[int], GroupDefinition]] = None,
        event_hook: Optional[EventHook] = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if not stages:
            raise ValueError("at least one stage is required")
        self.store = store
        self.stages = tuple(stages)
        self.sink = sink
        self.groups = tuple(groups or ())
        self.group_loader = group_loader
        self.event_hook = event_hook
        self.clock = clock

    def _emit(self, event: str, **details: Any) -> None:
        if self.event_hook is not None:
            self.event_hook(event, details)

    def _get_group(self, group_id: int) -> GroupDefinition:
        for group in self.groups:
            if group.group_id == group_id:
                return group
        if self.group_loader is not None:
            return self.group_loader(group_id)
        raise CheckpointError(f"group {group_id} is not available for recovery")

    @staticmethod
    def _outcome_digest(group: GroupDefinition, stage_index: int, outcome: StageOutcome) -> str:
        if outcome.digest:
            return outcome.digest
        digest = hashlib.sha256()
        digest.update(str(group.group_id).encode())
        digest.update(str(stage_index).encode())
        for effect in outcome.effects:
            digest.update(effect.key.encode("utf-8"))
            digest.update(effect.payload)
        return digest.hexdigest()

    def _check_control(
        self,
        cancel_token: Optional[CancelToken],
        deadline: Optional[float],
        group_id: int,
        stage_index: int,
    ) -> None:
        if cancel_token is not None and cancel_token.cancelled:
            raise CancelRequested(f"cancellation requested before {group_id}:{stage_index}")
        if deadline is not None and self.clock() >= deadline:
            raise RecoveryBudgetExceeded(f"recovery deadline exceeded before {group_id}:{stage_index}")

    def _run_group(
        self,
        group: GroupDefinition,
        cancel_token: Optional[CancelToken],
        deadline: Optional[float],
        report: RecoveryReport,
    ) -> None:
        pending = self.store.state.pending
        if pending is not None and pending.group_id == group.group_id:
            if pending.position != group.position:
                raise CheckpointError("group position changed between checkpoint and recovery")
            cursor = pending.stage_cursor
            if cursor > len(self.stages):
                raise CheckpointError("checkpoint stage cursor is beyond stage count")
        else:
            expected_group = self.store.state.committed_group_id + 1
            if group.group_id != expected_group:
                raise CheckpointError(
                    f"groups must be contiguous: expected {expected_group}, got {group.group_id}"
                )
            self.store.begin_group(group.group_id, group.position, len(self.stages))
            cursor = 0
            self._emit(
                "group_begin",
                group_id=group.group_id,
                position=group.position,
                stage_cursor=cursor,
            )

        stage_state: dict[str, Any] = {}
        for stage_index in range(cursor, len(self.stages)):
            self._check_control(cancel_token, deadline, group.group_id, stage_index)
            self._emit(
                "stage_start",
                group_id=group.group_id,
                stage_index=stage_index,
                stage_name=self.stage_name(stage_index),
            )
            context = StageContext(
                group=group,
                stage_index=stage_index,
                store=self.store,
                sink=self.sink,
                state=stage_state,
                deadline=deadline,
                cancel_token=cancel_token,
                clock=self.clock,
            )
            outcome = self.stages[stage_index](context)

            if outcome.effects:
                if self.sink is None:
                    raise CheckpointError("stage returned effects without a durable sink")
                applied_result = self.sink.apply_batch(outcome.effects)
                report.effects_dispatched += len(outcome.effects)
                if isinstance(applied_result, int):
                    report.effects_applied += applied_result
                else:
                    report.effects_applied += len(outcome.effects)
            self._emit(
                "effects_committed",
                group_id=group.group_id,
                stage_index=stage_index,
                effect_count=len(outcome.effects),
            )

            digest = self._outcome_digest(group, stage_index, outcome)
            self.store.mark_stage_completed(digest)
            report.stages_completed += 1
            self._emit(
                "stage_checkpointed",
                group_id=group.group_id,
                stage_index=stage_index,
                stage_cursor=stage_index + 1,
                digest=digest,
            )
            self._check_control(cancel_token, deadline, group.group_id, stage_index + 1)

        self.store.commit_group(group.group_id, group.position)
        report.groups_completed += 1
        report.committed_group_id = self.store.state.committed_group_id
        report.committed_position = self.store.state.committed_position
        self._emit(
                "group_committed",
                group_id=group.group_id,
                position=group.position,
            )

    def stage_name(self, stage_index: int) -> str:
        return getattr(self.stages[stage_index], "__name__", f"stage_{stage_index}")

    def run(
        self,
        *,
        cancel_token: Optional[CancelToken] = None,
        deadline_seconds: Optional[float] = None,
        max_groups: Optional[int] = None,
    ) -> RecoveryReport:
        started = self.clock()
        report = RecoveryReport(started_at=started)
        deadline = started + deadline_seconds if deadline_seconds is not None else None
        try:
            pending = self.store.state.pending
            if pending is not None:
                group = self._get_group(pending.group_id)
                report.resumed_group_id = pending.group_id
                report.resumed_stage_cursor = pending.stage_cursor
                report.groups_seen += 1
                self._run_group(group, cancel_token, deadline, report)

            processed = 0
            for group in self.groups:
                if group.group_id <= self.store.state.committed_group_id:
                    continue
                if max_groups is not None and processed >= max_groups:
                    break
                self._check_control(cancel_token, deadline, group.group_id, 0)
                report.groups_seen += 1
                self._run_group(group, cancel_token, deadline, report)
                processed += 1
        except CancelRequested as exc:
            report.cancelled = True
            report.cancellation_reason = str(exc)
        finally:
            report.elapsed_seconds = self.clock() - started
            report.committed_group_id = self.store.state.committed_group_id
            report.committed_position = self.store.state.committed_position
        return report

    def recover(
        self,
        *,
        deadline_seconds: float = 15.0,
        cancel_token: Optional[CancelToken] = None,
    ) -> RecoveryReport:
        return self.run(cancel_token=cancel_token, deadline_seconds=deadline_seconds)
