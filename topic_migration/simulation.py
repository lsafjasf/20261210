"""End-to-end migration simulation with the product SLA checks."""

from __future__ import annotations

from dataclasses import dataclass, field

from .consumer import ConsumerGroup
from .migration import MigrationPlan, TopicMigrator
from .model import Cluster, Message


@dataclass(slots=True)
class SimulationConfig:
    backlog_messages: int = 1_000_000
    partitions: int = 16
    baseline_rate: float = 5_000.0
    throughput_factor: float = 0.75
    budget_seconds: float = 600.0
    incoming_rate: float = 0.0
    initial_consumed: int = 0
    duplicate_injections: int = 1
    batch_size: int = 2_000
    consume_batch_size: int = 5_000

    def validate(self) -> list[str]:
        problems: list[str] = []
        if self.backlog_messages < 0:
            problems.append("backlog_messages must be non-negative")
        if self.partitions <= 0:
            problems.append("partitions must be positive")
        if self.baseline_rate <= 0:
            problems.append("baseline_rate must be positive")
        if not 0.75 <= self.throughput_factor <= 1:
            problems.append("throughput_factor must be in [0.75, 1]")
        if not 0 < self.budget_seconds <= 600:
            problems.append("budget_seconds must be in (0, 600]")
        if self.incoming_rate < 0:
            problems.append("incoming_rate must be non-negative")
        if self.initial_consumed < 0:
            problems.append("initial_consumed must be non-negative")
        if self.initial_consumed > self.backlog_messages:
            problems.append("initial_consumed cannot exceed backlog_messages")
        if self.duplicate_injections < 0:
            problems.append("duplicate_injections must be non-negative")
        if self.batch_size <= 0 or self.consume_batch_size <= 0:
            problems.append("batch sizes must be positive")
        return problems


@dataclass(slots=True)
class SimulationResult:
    config: SimulationConfig
    report: dict[str, object]
    source_messages: int
    target_messages: int
    target_positions: dict[int, int]
    notes: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return bool(self.report.get("ok"))


def _populate_source(
    cluster: Cluster, topic: str, total: int, partitions: int
) -> None:
    per_partition = total // partitions
    remainder = total % partitions
    for partition in range(partitions):
        count = per_partition + (1 if partition < remainder else 0)
        for offset in range(count):
            cluster.append(
                topic,
                partition,
                Message(msg_id=f"{topic}-{partition}-{offset}"),
            )


def _consume_prefix(
    cluster: Cluster,
    group: ConsumerGroup,
    partitions: int,
    count: int,
    batch_size: int,
) -> None:
    """Consume a source prefix, used to prove checkpoint translation."""

    remaining = count
    for partition in range(partitions):
        if remaining <= 0:
            break
        log = cluster.partition(group.topic, partition)
        take = min(remaining, log.high_watermark)
        while take > 0:
            step = min(take, batch_size)
            group.consume(cluster, partition, step, track_duplicates=False)
            take -= step
            remaining -= step


def run_simulation(config: SimulationConfig | None = None) -> SimulationResult:
    config = config or SimulationConfig()
    problems = config.validate()
    if problems:
        raise ValueError("; ".join(problems))
    if config.backlog_messages % config.partitions == 0:
        capacity = config.backlog_messages // config.partitions
    else:
        capacity = config.backlog_messages // config.partitions + 1
    if config.initial_consumed > capacity:
        raise ValueError("initial_consumed must fit in the first partition")

    source = Cluster("source")
    target = Cluster("target")
    source.create_topic("orders", config.partitions)
    target.create_topic("orders", config.partitions)
    _populate_source(source, "orders", config.backlog_messages, config.partitions)

    group = ConsumerGroup("orders-cg", "orders")
    group.initialize({p: 0 for p in range(config.partitions)})
    if config.initial_consumed:
        _consume_prefix(
            source,
            group,
            config.partitions,
            config.initial_consumed,
            config.consume_batch_size,
        )

    plan = MigrationPlan(
        source="source",
        target="target",
        topic="orders",
        partitions=config.partitions,
        backlog_messages=source.total_messages("orders"),
        baseline_rate=config.baseline_rate,
        throughput_factor=config.throughput_factor,
        budget_seconds=config.budget_seconds,
        incoming_rate=config.incoming_rate,
        batch_size=config.batch_size,
    )
    migrator = TopicMigrator(source, target, "orders", group, plan)
    report = migrator.migrate()

    for partition in range(config.partitions):
        while True:
            consumed = migrator.target_group.consume(
                target,
                partition,
                config.consume_batch_size,
                track_duplicates=False,
            )
            if consumed == 0:
                break
    if config.duplicate_injections:
        migrator.target_group.record_redelivery(0, config.duplicate_injections)

    report = migrator.verify()
    notes = [
        "info: source consumers are paused at the checkpoint snapshot",
        "info: target consumers resume from the translated source checkpoint",
    ]
    if config.duplicate_injections:
        notes.append(
            "info: injected at-least-once retries are included in duplicate delivery"
        )

    return SimulationResult(
        config=config,
        report=report.to_dict(),
        source_messages=source.total_messages("orders"),
        target_messages=target.total_messages("orders"),
        target_positions=dict(migrator.target_group.positions),
        notes=notes,
    )
