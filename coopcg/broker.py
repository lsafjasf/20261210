"""In-memory broker: append-only partition logs with committed offsets."""

from __future__ import annotations

import threading
from dataclasses import dataclass, field


class FencedError(Exception):
    """Raised when a stale member epoch/generation talks to the coordinator."""


class UnknownPartition(Exception):
    """Raised when a call references a partition the broker does not host."""


@dataclass
class Partition:
    topic: str
    index: int
    high_watermark: int = 0
    committed_offset: int = 0
    lock: threading.RLock = field(default_factory=threading.RLock)

    def append(self, count: int) -> range:
        with self.lock:
            first = self.high_watermark
            self.high_watermark += count
            return range(first, self.high_watermark)

    def fetch(self, offset: int, max_records: int) -> list[int]:
        with self.lock:
            end = min(self.high_watermark, offset + max_records)
            if offset > end:
                return []
            return list(range(offset, end))

    def commit(self, offset: int) -> None:
        with self.lock:
            if offset > self.committed_offset:
                self.committed_offset = offset


class Broker:
    """Append-only log storage. Offsets mean "next offset to consume"."""

    def __init__(self, topic: str, num_partitions: int):
        self.topic = topic
        self.partitions: dict[int, Partition] = {
            i: Partition(topic, i) for i in range(num_partitions)
        }
        self._lock = threading.RLock()

    @property
    def num_partitions(self) -> int:
        return len(self.partitions)

    def _partition(self, partition: int) -> Partition:
        try:
            return self.partitions[partition]
        except KeyError as exc:
            raise UnknownPartition(str(partition)) from exc

    def produce(self, partition: int, count: int = 1) -> range:
        return self._partition(partition).append(count)

    def fetch(self, partition: int, offset: int, max_records: int) -> list[int]:
        return self._partition(partition).fetch(offset, max_records)

    def commit(self, partition: int, offset: int) -> None:
        self._partition(partition).commit(offset)

    def committed(self, partition: int) -> int:
        return self._partition(partition).committed_offset

    def high_watermark(self, partition: int) -> int:
        return self._partition(partition).high_watermark

    def total_records(self) -> int:
        with self._lock:
            return sum(p.high_watermark for p in self.partitions.values())

    def total_committed(self) -> int:
        with self._lock:
            return sum(p.committed_offset for p in self.partitions.values())
