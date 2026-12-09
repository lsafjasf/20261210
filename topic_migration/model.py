"""In-memory domain model used by the migration simulator.

The production implementation would map these primitives to broker APIs.  The
important part for migration safety is that message ids are globally stable and
partition offsets only move forward.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Iterable, Iterator


class DuplicateMessageError(ValueError):
    """A non-idempotent append attempted to reuse a message id."""


class OffsetRegressionError(ValueError):
    """A consumer group tried to commit behind its current position."""


@dataclass(frozen=True, slots=True)
class Message:
    msg_id: str
    payload: bytes = b""
    origin_offset: int | None = None


@dataclass(slots=True)
class PartitionLog:
    topic: str
    partition: int
    messages: list[Message] = field(default_factory=list)
    _offset_by_id: dict[str, int] = field(default_factory=dict)

    @property
    def high_watermark(self) -> int:
        return len(self.messages)

    @property
    def next_offset(self) -> int:
        return len(self.messages)

    def append(self, message: Message) -> int:
        if message.msg_id in self._offset_by_id:
            raise DuplicateMessageError(f"duplicate message id: {message.msg_id}")
        offset = len(self.messages)
        self.messages.append(message)
        self._offset_by_id[message.msg_id] = offset
        return offset

    def append_once(self, message: Message) -> tuple[int, bool]:
        """Idempotently append; returns ``(offset, created)``."""

        existing = self._offset_by_id.get(message.msg_id)
        if existing is not None:
            return existing, False
        return self.append(message), True

    def contains(self, msg_id: str) -> bool:
        return msg_id in self._offset_by_id

    def offset_of(self, msg_id: str) -> int:
        return self._offset_by_id[msg_id]

    def message_at(self, offset: int) -> Message:
        return self.messages[offset]

    def read(self, start: int, limit: int) -> list[Message]:
        if start < 0 or limit < 0:
            raise ValueError("start and limit must be non-negative")
        if start >= len(self.messages) or limit == 0:
            return []
        return self.messages[start : start + limit]

    def iter_from(self, start: int) -> Iterator[tuple[int, Message]]:
        for offset in range(max(start, 0), len(self.messages)):
            yield offset, self.messages[offset]


@dataclass(slots=True)
class Cluster:
    name: str
    topics: dict[str, dict[int, PartitionLog]] = field(default_factory=dict)

    def create_topic(self, topic: str, partitions: int) -> None:
        if topic in self.topics:
            raise ValueError(f"topic already exists on {self.name}: {topic}")
        if partitions <= 0:
            raise ValueError("partitions must be positive")
        self.topics[topic] = {
            partition: PartitionLog(topic, partition) for partition in range(partitions)
        }

    def topic(self, topic: str) -> dict[int, PartitionLog]:
        try:
            return self.topics[topic]
        except KeyError as exc:
            raise KeyError(f"unknown topic {topic!r} on cluster {self.name!r}") from exc

    def partition(self, topic: str, partition: int) -> PartitionLog:
        try:
            return self.topic(topic)[partition]
        except KeyError as exc:
            raise KeyError(f"unknown partition {partition} for {topic!r}") from exc

    def append(self, topic: str, partition: int, message: Message) -> int:
        return self.partition(topic, partition).append(message)

    def total_messages(self, topic: str) -> int:
        return sum(log.high_watermark for log in self.topic(topic).values())

    def iter_topic(self, topic: str) -> Iterable[tuple[int, int, Message]]:
        for partition, log in self.topic(topic).items():
            for offset, message in log.iter_from(0):
                yield partition, offset, message
