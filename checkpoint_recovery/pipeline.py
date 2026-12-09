"""Concrete multi-stage checkpoint pipeline used by tests and acceptance."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Optional

from .checkpoint import CheckpointStore
from .faults import CrashPlan
from .processor import (
    CancelToken,
    GroupDefinition,
    GroupProcessor,
    RecoveryReport,
    StageContext,
    StageOutcome,
)
from .sink import DurableEffectSink, EffectRecord

STAGE_VALIDATE = 0
STAGE_DELIVER = 1
STAGE_PUBLISH = 2
STAGE_NAMES = ("validate", "deliver", "publish")


class PipelineError(RuntimeError):
    """The reference workload violated its deterministic invariants."""


@dataclass(frozen=True)
class WorkItem:
    record_id: int
    payload: bytes


@dataclass(frozen=True)
class Workload:
    group_count: int
    records_per_group: int
    value_size: int
    seed: int
    groups: tuple[GroupDefinition, ...]
    state_bytes: int

    @property
    def total_records(self) -> int:
        return self.group_count * self.records_per_group

    @property
    def expected_effect_count(self) -> int:
        return self.total_records + self.group_count

    def group_digest(self, group: GroupDefinition) -> str:
        digest = hashlib.sha256()
        digest.update(self.seed.to_bytes(8, "little", signed=False))
        digest.update(group.group_id.to_bytes(8, "little", signed=False))
        for item in group.items:
            digest.update(int(item.record_id).to_bytes(8, "little", signed=False))
            digest.update(item.payload)
        return digest.hexdigest()


def build_workload(
    group_count: int = 24,
    records_per_group: int = 64,
    value_size: int = 128,
    seed: int = 20261210,
) -> Workload:
    if group_count <= 0 or records_per_group <= 0 or value_size < 8:
        raise ValueError("invalid workload dimensions")
    groups: list[GroupDefinition] = []
    state_bytes = 0
    for group_id in range(1, group_count + 1):
        items: list[WorkItem] = []
        for record_id in range(1, records_per_group + 1):
            prefix = (seed ^ (group_id << 20) ^ (record_id << 8)).to_bytes(
                8, "little", signed=False
            )
            body = bytes(
                (seed + group_id * 7 + record_id * 13 + offset * 3) & 0xFF
                for offset in range(value_size - 8)
            )
            payload = prefix + body
            items.append(WorkItem(record_id=record_id, payload=payload))
            state_bytes += 8 + len(payload)
        groups.append(
            GroupDefinition(
                group_id=group_id,
                position=group_id * records_per_group,
                payload=b"",
                items=tuple(items),
                metadata={"records_per_group": records_per_group},
            )
        )
    return Workload(
        group_count=group_count,
        records_per_group=records_per_group,
        value_size=value_size,
        seed=seed,
        groups=tuple(groups),
        state_bytes=state_bytes,
    )


class CheckpointPipeline:
    """Wire the three-stage reference workload to checkpoint and effect stores."""

    def __init__(
        self,
        root: str | Path,
        workload: Optional[Workload] = None,
        *,
        crash_plan: Optional[CrashPlan] = None,
        cancel_token: Optional[CancelToken] = None,
    ) -> None:
        self.root = Path(root)
        self.checkpoint_dir = self.root / "checkpoint"
        self.store = CheckpointStore(self.checkpoint_dir)
        self.sink = DurableEffectSink(self.root / "effects.db")
        self.workload = workload or build_workload()
        self.crash_plan = crash_plan or CrashPlan()
        self.cancel_token = cancel_token
        self.processor = GroupProcessor(
            self.store,
            [self.validate_stage, self.deliver_stage, self.publish_stage],
            sink=self.sink,
            groups=self.workload.groups,
            event_hook=self._on_processor_event,
        )

    def close(self) -> None:
        self.sink.close()

    def __enter__(self) -> "CheckpointPipeline":
        return self

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> None:
        self.close()

    def _on_processor_event(self, event: str, details: dict[str, Any]) -> None:
        group_id = int(details.get("group_id", 0)) or None
        if event == "group_begin":
            self.crash_plan.maybe_crash("group_begin", group_id)
        elif event == "stage_start":
            stage_index = int(details["stage_index"])
            if stage_index == STAGE_VALIDATE:
                self.crash_plan.maybe_crash("validate_start", group_id)
        elif event == "effects_committed":
            stage_index = int(details["stage_index"])
            if stage_index == STAGE_DELIVER:
                self.crash_plan.maybe_crash("deliver_effects_committed", group_id)
            elif stage_index == STAGE_PUBLISH:
                self.crash_plan.maybe_crash("publish_effects_committed", group_id)
        elif event == "stage_checkpointed":
            stage_index = int(details["stage_index"])
            point = {
                STAGE_VALIDATE: "validate_checkpointed",
                STAGE_DELIVER: "deliver_checkpointed",
                STAGE_PUBLISH: "publish_checkpointed",
            }[stage_index]
            self.crash_plan.maybe_crash(point, group_id)
        elif event == "group_committed":
            self.crash_plan.maybe_crash("group_committed", group_id)

    def run(self, *, deadline_seconds: Optional[float] = None, max_groups: Optional[int] = None) -> RecoveryReport:
        return self.processor.run(
            cancel_token=self.cancel_token,
            deadline_seconds=deadline_seconds,
            max_groups=max_groups,
        )

    def recover(self, deadline_seconds: float = 15.0) -> RecoveryReport:
        return self.processor.recover(
            deadline_seconds=deadline_seconds,
            cancel_token=self.cancel_token,
        )

    def storage_metrics(self) -> dict[str, Any]:
        checkpoint_bytes = self.store.checkpoint_bytes()
        state_bytes = self.workload.state_bytes
        return {
            "state_bytes": state_bytes,
            "checkpoint_bytes": checkpoint_bytes,
            "checkpoint_overhead_ratio": checkpoint_bytes / state_bytes if state_bytes else 0.0,
            "effect_store_bytes": self.sink.file_bytes(),
        }

    def verify(self) -> dict[str, Any]:
        delivery_count = self.sink.count("delivery")
        publish_count = self.sink.count("publish")
        missing: list[str] = []
        payload_mismatches = 0
        for group in self.workload.groups:
            for item in group.items:
                key = f"delivery:{group.group_id}:{item.record_id}"
                row = self.sink.connection.execute(
                    "SELECT payload FROM effects WHERE effect_key = ?", (key,)
                ).fetchone()
                if row is None:
                    missing.append(key)
                elif bytes(row["payload"]) != item.payload:
                    payload_mismatches += 1
            publish_key = f"publish:{group.group_id}"
            row = self.sink.connection.execute(
                "SELECT payload FROM effects WHERE effect_key = ?", (publish_key,)
            ).fetchone()
            if row is None or bytes(row["payload"]) != self.workload.group_digest(group).encode():
                missing.append(publish_key)
        state = self.store.state
        complete = (
            not missing
            and payload_mismatches == 0
            and delivery_count == self.workload.total_records
            and publish_count == self.workload.group_count
            and state.pending is None
            and state.committed_group_id == self.workload.group_count
            and state.committed_position == self.workload.total_records
        )
        return {
            "ok": complete,
            "delivery_count": delivery_count,
            "publish_count": publish_count,
            "expected_delivery_count": self.workload.total_records,
            "expected_publish_count": self.workload.group_count,
            "missing_effects": missing[:20],
            "missing_count": len(missing),
            "payload_mismatches": payload_mismatches,
            "committed_group_id": state.committed_group_id,
            "committed_position": state.committed_position,
            "pending_group_id": state.pending.group_id if state.pending else None,
        }

    def validate_stage(self, context: StageContext) -> StageOutcome:
        context.check_cancel()
        context.check_deadline()
        group = context.group
        seen: set[int] = set()
        digest = hashlib.sha256()
        for offset, item in enumerate(group.items):
            if item.record_id in seen:
                raise PipelineError(f"duplicate record {item.record_id} in group {group.group_id}")
            seen.add(item.record_id)
            digest.update(group.group_id.to_bytes(8, "little"))
            digest.update(item.record_id.to_bytes(8, "little"))
            digest.update(item.payload)
            if offset % 64 == 63:
                context.check_cancel()
                context.check_deadline()
        return StageOutcome(digest=digest.hexdigest())

    def deliver_stage(self, context: StageContext) -> StageOutcome:
        context.check_cancel()
        context.check_deadline()
        group = context.group
        effects: list[EffectRecord] = []
        for sequence, item in enumerate(group.items):
            effects.append(
                EffectRecord(
                    key=f"delivery:{group.group_id}:{item.record_id}",
                    kind="delivery",
                    payload=item.payload,
                    group_id=group.group_id,
                    stage_index=STAGE_DELIVER,
                    sequence=sequence,
                )
            )
            if sequence % 64 == 63:
                context.check_cancel()
                context.check_deadline()
        digest = hashlib.sha256(
            "|".join(effect.key for effect in effects).encode("utf-8")
        ).hexdigest()
        return StageOutcome(digest=digest, effects=tuple(effects))

    def publish_stage(self, context: StageContext) -> StageOutcome:
        context.check_cancel()
        context.check_deadline()
        group = context.group
        digest = self.workload.group_digest(group)
        effect = EffectRecord(
            key=f"publish:{group.group_id}",
            kind="publish",
            payload=digest.encode("ascii"),
            group_id=group.group_id,
            stage_index=STAGE_PUBLISH,
            sequence=0,
        )
        return StageOutcome(digest=digest, effects=(effect,))
