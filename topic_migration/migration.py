"""Capacity planning and the topic migration state machine."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from enum import Enum

from .consumer import ConsumerGroup
from .model import Cluster, Message


class MigrationError(RuntimeError):
    """The migration state machine rejected an unsafe transition."""


class MigrationPhase(str, Enum):
    PRECHECK = "precheck"
    BACKFILL = "backfill"
    FROZEN = "frozen"
    TAIL_DRAINED = "tail_drained"
    CUTOVER = "cutover"
    VERIFIED = "verified"
    ROLLED_BACK = "rolled_back"


@dataclass(frozen=True, slots=True)
class MigrationPlan:
    """Capacity assumptions for one topic migration.

    ``throughput_factor`` is the fraction of the normal consumer baseline that
    remains available while migration is running.  The product contract allows
    it to dip to 0.75, so the default plan proves the SLA at that value rather
    than at the optimistic full-throughput value.
    """

    source: str
    target: str
    topic: str
    partitions: int
    backlog_messages: int
    baseline_rate: float
    throughput_factor: float = 0.75
    budget_seconds: float = 600.0
    incoming_rate: float = 0.0
    max_duplicate_rate: float = 0.0001
    batch_size: int = 2_000

    @property
    def effective_rate(self) -> float:
        return self.baseline_rate * self.throughput_factor

    @property
    def net_catch_up_rate(self) -> float:
        return self.effective_rate - self.incoming_rate

    @property
    def catch_up_seconds(self) -> float:
        if self.backlog_messages <= 0:
            return 0.0
        if self.net_catch_up_rate <= 0:
            return float("inf")
        return self.backlog_messages / self.net_catch_up_rate

    @property
    def minimum_baseline_rate(self) -> float:
        required_net = self.backlog_messages / self.budget_seconds
        if self.throughput_factor <= 0:
            return float("inf")
        return (required_net + self.incoming_rate) / self.throughput_factor

    def violations(self) -> list[str]:
        problems: list[str] = []
        if self.backlog_messages < 0:
            problems.append("backlog_messages must be non-negative")
        if self.baseline_rate <= 0:
            problems.append("baseline_rate must be positive")
        if not 0.75 <= self.throughput_factor <= 1:
            problems.append("throughput_factor must be in [0.75, 1]")
        if self.budget_seconds <= 0 or self.budget_seconds > 600:
            problems.append("budget_seconds must be in (0, 600]")
        if self.incoming_rate < 0:
            problems.append("incoming_rate must be non-negative")
        if self.net_catch_up_rate <= 0:
            problems.append("incoming rate reaches or exceeds effective copy rate")
        elif self.catch_up_seconds > self.budget_seconds:
            problems.append(
                f"catch-up needs {self.catch_up_seconds:.1f}s, "
                f"budget is {self.budget_seconds:.1f}s"
            )
        if not 0 < self.max_duplicate_rate <= 0.0001:
            problems.append("max_duplicate_rate must be in (0, 0.0001]")
        if self.batch_size <= 0:
            problems.append("batch_size must be positive")
        return problems


@dataclass(slots=True)
class MigrationReport:
    source: str
    target: str
    topic: str
    phase: str
    backlog_messages: int
    copied_messages: int
    deduplicated_copies: int
    elapsed_seconds: float
    effective_rate: float
    throughput_factor: float
    consumer_deliveries: int
    duplicate_deliveries: int
    duplicate_rate: float
    duplicate_rate_limit: float
    acked_messages: int
    acked_lost: int
    offset_disorders: int
    partition_offset_errors: int
    requirements_met: dict[str, bool] = field(default_factory=dict)
    failures: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.failures and all(self.requirements_met.values())

    def to_dict(self) -> dict[str, object]:
        data = asdict(self)
        data["ok"] = self.ok
        return data


def _strictly_below(value: float, limit: float) -> bool:
    return value < limit


class TopicMigrator:
    """Moves one topic and its consumer checkpoint from source to target.

    Safety model:
    * backfill is idempotent by stable ``msg_id``;
    * source writes are frozen before the tail watermark is captured;
    * the target consumer checkpoint is translated from the source checkpoint
      only after every acked source record is present on the target;
    * consumers are paused for the checkpoint snapshot and resumed on the
      target, so no position can move backwards.
    """

    def __init__(
        self,
        source: Cluster,
        target: Cluster,
        topic: str,
        source_group: ConsumerGroup,
        plan: MigrationPlan | None = None,
        target_group: ConsumerGroup | None = None,
    ) -> None:
        source_logs = source.topic(topic)
        target_logs = target.topic(topic)
        if set(source_logs) != set(target_logs):
            raise MigrationError("source and target partition sets differ")
        if target.total_messages(topic) != 0:
            raise MigrationError("target topic must be empty when migration starts")
        if source_group.topic != topic:
            raise MigrationError("source consumer group belongs to another topic")

        partitions = len(source_logs)
        if plan is None:
            plan = MigrationPlan(
                source=source.name,
                target=target.name,
                topic=topic,
                partitions=partitions,
                backlog_messages=source.total_messages(topic),
                baseline_rate=5_000.0,
            )
        if plan.partitions != partitions:
            raise MigrationError("plan partition count does not match topic")

        self.source = source
        self.target = target
        self.topic = topic
        self.source_group = source_group
        self.target_group = target_group or ConsumerGroup(
            group_id=source_group.group_id, topic=topic
        )
        self.plan = plan
        self.partitions = sorted(source_logs)
        self._watermarks = {partition: 0 for partition in self.partitions}
        self._frozen_hw: dict[int, int] | None = None
        self._state = MigrationPhase.PRECHECK
        self._copied = 0
        self._deduplicated = 0
        self._elapsed = 0.0
        self._initial_backlog = source.total_messages(topic)
        self._translated_positions: dict[int, int] = {}
        self._active = source

    @property
    def state(self) -> MigrationPhase:
        return self._state

    @property
    def active_cluster(self) -> Cluster:
        return self._active

    @property
    def remaining_backlog(self) -> int:
        return sum(
            self.source.partition(self.topic, partition).high_watermark
            - self._watermarks[partition]
            for partition in self.partitions
        )

    def begin(self) -> None:
        if self._state is not MigrationPhase.PRECHECK:
            raise MigrationError(f"cannot begin from {self._state.value}")
        problems = self.plan.violations()
        if self._initial_backlog > self.plan.backlog_messages:
            problems.append(
                "actual backlog exceeds planned backlog: "
                f"{self._initial_backlog} > {self.plan.backlog_messages}"
            )
        if problems:
            raise MigrationError("; ".join(problems))
        self._state = MigrationPhase.BACKFILL

    def copy_available(self, limit: int | None = None) -> int:
        """Copy up to ``limit`` records, preserving per-partition order."""

        if self._state not in (MigrationPhase.BACKFILL, MigrationPhase.FROZEN):
            raise MigrationError(f"cannot copy from {self._state.value}")

        copied_now = 0
        remaining = limit
        while remaining is None or remaining > 0:
            progressed = False
            for partition in self.partitions:
                source_log = self.source.partition(self.topic, partition)
                start = self._watermarks[partition]
                available = source_log.high_watermark - start
                if available <= 0:
                    continue
                if remaining is None:
                    take = min(available, self.plan.batch_size)
                else:
                    take = min(available, remaining, self.plan.batch_size)
                if take <= 0:
                    continue
                batch = source_log.read(start, take)
                for message in batch:
                    _, created = self.target.partition(self.topic, partition).append_once(
                        message
                    )
                    if created:
                        self._copied += 1
                    else:
                        self._deduplicated += 1
                self._watermarks[partition] = start + len(batch)
                copied_now += len(batch)
                progressed = True
                if remaining is not None:
                    remaining -= len(batch)
                    if remaining <= 0:
                        break
            if not progressed:
                break

        if copied_now and self.plan.net_catch_up_rate > 0:
            self._elapsed += copied_now / self.plan.net_catch_up_rate
        return copied_now

    def copy_all(self) -> int:
        total = 0
        while True:
            copied = self.copy_available()
            if not copied:
                return total
            total += copied

    def freeze(self) -> None:
        if self._state is not MigrationPhase.BACKFILL:
            raise MigrationError(f"cannot freeze from {self._state.value}")
        self._frozen_hw = {
            partition: self.source.partition(self.topic, partition).high_watermark
            for partition in self.partitions
        }
        self._state = MigrationPhase.FROZEN

    def drain_tail(self) -> int:
        if self._state is not MigrationPhase.FROZEN:
            raise MigrationError(f"cannot drain tail from {self._state.value}")
        assert self._frozen_hw is not None
        for partition, frozen_hw in self._frozen_hw.items():
            current = self.source.partition(self.topic, partition).high_watermark
            if current != frozen_hw:
                raise MigrationError(
                    f"source partition {partition} moved after freeze: "
                    f"{frozen_hw} -> {current}"
                )
        drained = self.copy_all()
        for partition, frozen_hw in self._frozen_hw.items():
            if self._watermarks[partition] != frozen_hw:
                raise MigrationError(
                    f"partition {partition} tail not drained: "
                    f"{self._watermarks[partition]}/{frozen_hw}"
                )
        self._state = MigrationPhase.TAIL_DRAINED
        return drained

    def cutover(self) -> None:
        if self._state is not MigrationPhase.TAIL_DRAINED:
            raise MigrationError(f"cannot cut over from {self._state.value}")
        if self._frozen_hw is None:
            raise MigrationError("tail watermark was not captured")

        self.source_group.pause()
        try:
            for partition in self.partitions:
                source_log = self.source.partition(self.topic, partition)
                if source_log.high_watermark != self._frozen_hw[partition]:
                    raise MigrationError(f"source partition {partition} is not frozen")
                source_position = self.source_group.position(partition)
                if source_position > source_log.high_watermark:
                    raise MigrationError(
                        f"source checkpoint {source_position} exceeds "
                        f"partition {partition} watermark"
                    )

                target_log = self.target.partition(self.topic, partition)
                for offset in range(source_position):
                    message = source_log.message_at(offset)
                    if not target_log.contains(message.msg_id):
                        raise MigrationError(
                            f"acked message missing on target: "
                            f"p{partition}@{offset} {message.msg_id}"
                        )

                if source_position == 0:
                    translated = 0
                else:
                    last_acked = source_log.message_at(source_position - 1)
                    translated = target_log.offset_of(last_acked.msg_id) + 1
                self._translated_positions[partition] = translated

            self.target_group.initialize(self._translated_positions)
        except Exception:
            self.source_group.resume()
            raise
        self.target_group.resume()
        self._active = self.target
        self._state = MigrationPhase.CUTOVER

    def rollback(self) -> None:
        """Abort before cutover and discard the unpublished target draft."""

        if self._state in (
            MigrationPhase.CUTOVER,
            MigrationPhase.VERIFIED,
            MigrationPhase.ROLLED_BACK,
        ):
            raise MigrationError(f"cannot roll back from {self._state.value}")
        self.source_group.resume()
        self.target.topics.pop(self.topic, None)
        self._active = self.source
        self._state = MigrationPhase.ROLLED_BACK

    def verify(self) -> MigrationReport:
        if self._state not in (MigrationPhase.CUTOVER, MigrationPhase.VERIFIED):
            raise MigrationError(f"cannot verify from {self._state.value}")

        acked_lost = 0
        missing_messages = 0
        partition_offset_errors = 0
        for partition in self.partitions:
            source_log = self.source.partition(self.topic, partition)
            target_log = self.target.partition(self.topic, partition)
            source_position = self.source_group.position(partition)
            translated = self._translated_positions.get(partition, 0)
            target_position = self.target_group.position(partition)

            if target_position < translated:
                partition_offset_errors += 1
            for offset, message in source_log.iter_from(0):
                if not target_log.contains(message.msg_id):
                    missing_messages += 1
                    if offset < source_position:
                        acked_lost += 1

        deliveries = self.source_group.deliveries + self.target_group.deliveries
        duplicates = (
            self.source_group.duplicate_deliveries
            + self.target_group.duplicate_deliveries
        )
        duplicate_rate = duplicates / deliveries if deliveries else 0.0
        offset_disorders = (
            self.source_group.offset_regressions
            + self.target_group.offset_regressions
            + partition_offset_errors
        )

        capacity_ok = not self.plan.violations()
        catch_up_ok = self._elapsed <= min(self.plan.budget_seconds, 600.0)
        acked_loss_ok = acked_lost == 0
        offset_ok = offset_disorders == 0
        duplicate_ok = _strictly_below(
            duplicate_rate, self.plan.max_duplicate_rate
        )
        throughput_ok = self.plan.throughput_factor >= 0.75
        complete_copy_ok = missing_messages == 0

        requirements = {
            "capacity_plan_valid": capacity_ok,
            "catch_up_under_10_minutes": catch_up_ok,
            "zero_acked_loss": acked_loss_ok,
            "zero_offset_disorder": offset_ok,
            "duplicate_rate_below_0.01_percent": duplicate_ok,
            "throughput_at_least_75_percent": throughput_ok,
            "complete_topic_copy": complete_copy_ok,
        }
        failures: list[str] = []
        if not capacity_ok:
            failures.extend(self.plan.violations())
        if not catch_up_ok:
            failures.append(
                f"catch-up took {self._elapsed:.1f}s, budget is 600s"
            )
        if not acked_loss_ok:
            failures.append(f"{acked_lost} acked messages are missing on target")
        if not offset_ok:
            failures.append(f"{offset_disorders} offset disorder events")
        if not duplicate_ok:
            failures.append(f"duplicate delivery rate {duplicate_rate:.6f} is too high")
        if not complete_copy_ok:
            failures.append(f"{missing_messages} source messages are missing on target")

        report = MigrationReport(
            source=self.source.name,
            target=self.target.name,
            topic=self.topic,
            phase=self._state.value,
            backlog_messages=self._initial_backlog,
            copied_messages=self._copied,
            deduplicated_copies=self._deduplicated,
            elapsed_seconds=self._elapsed,
            effective_rate=self.plan.effective_rate,
            throughput_factor=self.plan.throughput_factor,
            consumer_deliveries=deliveries,
            duplicate_deliveries=duplicates,
            duplicate_rate=duplicate_rate,
            duplicate_rate_limit=self.plan.max_duplicate_rate,
            acked_messages=self.source_group.acked_messages,
            acked_lost=acked_lost,
            offset_disorders=offset_disorders,
            partition_offset_errors=partition_offset_errors,
            requirements_met=requirements,
            failures=failures,
        )
        if report.ok:
            self._state = MigrationPhase.VERIFIED
        return report

    def migrate(self) -> MigrationReport:
        self.begin()
        self.copy_all()
        self.freeze()
        self.drain_tail()
        self.cutover()
        return self.verify()
