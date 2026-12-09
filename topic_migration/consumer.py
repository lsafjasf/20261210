"""Consumer group checkpoints and at-least-once delivery accounting."""

from __future__ import annotations

from dataclasses import dataclass, field

from .model import Cluster, OffsetRegressionError


@dataclass(slots=True)
class ConsumerGroup:
    group_id: str
    topic: str
    positions: dict[int, int] = field(default_factory=dict)
    paused: bool = False
    deliveries: int = 0
    duplicate_deliveries: int = 0
    offset_regressions: int = 0
    _initialized: bool = False
    _delivered_keys: set[int] = field(default_factory=set, repr=False)

    def initialize(self, positions: dict[int, int]) -> None:
        if self._initialized:
            raise ValueError("consumer group positions are already initialized")
        for partition, position in positions.items():
            if partition < 0 or position < 0:
                raise ValueError("partition and position must be non-negative")
        self.positions = dict(positions)
        self._initialized = True

    def position(self, partition: int) -> int:
        return self.positions.get(partition, 0)

    def pause(self) -> None:
        self.paused = True

    def resume(self) -> None:
        self.paused = False

    def commit(self, partition: int, new_position: int) -> None:
        if new_position < 0:
            raise ValueError("position must be non-negative")
        current = self.position(partition)
        if new_position < current:
            self.offset_regressions += 1
            raise OffsetRegressionError(
                f"partition {partition}: {current} -> {new_position}"
            )
        self.positions[partition] = new_position

    def consume(
        self,
        cluster: Cluster,
        partition: int,
        limit: int,
        *,
        track_duplicates: bool = True,
    ) -> int:
        """Consume and ack a batch from the supplied cluster.

        The checkpoint is committed only after every record in the batch has
        been processed, which makes the batch the unit of ack atomicity.
        """

        if self.paused:
            raise RuntimeError("consumer group is paused")
        if limit < 0:
            raise ValueError("limit must be non-negative")

        log = cluster.partition(self.topic, partition)
        start = self.position(partition)
        messages = log.read(start, limit)
        if not messages:
            return 0

        self.deliveries += len(messages)
        if track_duplicates:
            for offset, message in log.iter_from(start):
                if offset >= start + len(messages):
                    break
                key = (partition << 40) | offset
                if key in self._delivered_keys:
                    self.duplicate_deliveries += 1
                else:
                    self._delivered_keys.add(key)

        self.commit(partition, start + len(messages))
        return len(messages)

    def record_redelivery(self, partition: int, count: int = 1) -> None:
        """Account for an at-least-once retry that does not rewind the checkpoint."""

        if count < 0:
            raise ValueError("count must be non-negative")
        self.deliveries += count
        self.duplicate_deliveries += count

    @property
    def acked_messages(self) -> int:
        return sum(self.positions.values())

    @property
    def duplicate_rate(self) -> float:
        if self.deliveries == 0:
            return 0.0
        return self.duplicate_deliveries / self.deliveries


def consumer_key(partition: int, offset: int) -> int:
    """Stable integer key for one partition offset."""

    if partition < 0 or partition >= (1 << 24):
        raise ValueError("partition is outside the supported range")
    if offset < 0 or offset >= (1 << 40):
        raise ValueError("offset is outside the supported range")
    return (partition << 40) | offset
