"""Thread-safe observability primitives for the consumer group.

Tracked continuously, including while a rebalance is in flight:
  * partition coverage: which member owns each partition;
  * consumption positions: fetched/processed/committed offsets per partition;
  * pause accounting: wall time with zero group-wide progress;
  * audit trail: every partition grant/revocation and generation event.
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field

from .coordinator import GenerationEvent


@dataclass
class PartitionAudit:
    partition: int
    owner: str | None
    generation: int
    event: str
    at: float


@dataclass
class PartitionPosition:
    fetched: int = 0
    processed: int = 0
    committed: int = 0


class Metrics:
    def __init__(self, broker, sample_interval: float = 0.01):
        self.broker = broker
        self.sample_interval = sample_interval
        self._lock = threading.RLock()

        self.delivered = 0
        self.duplicates = 0
        self.seen_keys: set[tuple[int, int]] = set()
        self.positions: dict[int, PartitionPosition] = {
            p: PartitionPosition() for p in broker.partitions
        }
        self.owners: dict[int, str | None] = {
            p: None for p in broker.partitions
        }
        self.audit: list[PartitionAudit] = []
        self.rebalance_events: list[GenerationEvent] = []

        self.group_pause_seconds = 0.0
        self.partition_pause_seconds: dict[int, float] = {
            p: 0.0 for p in broker.partitions
        }
        self._last_sample = time.monotonic()
        self._last_processed: dict[int, int] = {p: 0 for p in broker.partitions}
        self._stopped = False
        self._sampler = threading.Thread(
            target=self._sample_loop, name="metrics-sampler", daemon=True
        )
        self._sampler.start()

    # ------------------------------------------------------------- deliveries
    def record_fetched(self, partition: int, offset: int) -> None:
        with self._lock:
            position = self.positions[partition]
            if offset + 1 > position.fetched:
                position.fetched = offset + 1

    def record_delivered(self, partition: int, offset: int) -> bool:
        """Return False when this record is a redelivery (duplicate)."""
        with self._lock:
            key = (partition, offset)
            unique = key not in self.seen_keys
            if unique:
                self.seen_keys.add(key)
                self.delivered += 1
            else:
                self.duplicates += 1
            position = self.positions[partition]
            position.processed = max(position.processed, offset + 1)
            return unique

    def position_committed(
        self, member_id: str, partition: int, offset: int
    ) -> None:
        with self._lock:
            self.positions[partition].committed = max(
                self.positions[partition].committed, offset
            )

    # ------------------------------------------------------------ ownership
    def partition_granted(
        self, partition: int, owner: str, generation: int
    ) -> None:
        with self._lock:
            self.owners[partition] = owner
            self.audit.append(
                PartitionAudit(
                    partition, owner, generation, "grant", time.monotonic()
                )
            )

    def partition_revoked(
        self,
        partition: int,
        owner: str,
        generation: int,
        reason: str,
    ) -> None:
        with self._lock:
            self.owners[partition] = None
            self.audit.append(
                PartitionAudit(
                    partition, None, generation, f"revoke:{reason}",
                    time.monotonic(),
                )
            )

    # ------------------------------------------------------------- rebalance
    def rebalance_started(self, event: GenerationEvent) -> None:
        with self._lock:
            self.rebalance_events.append(event)

    def rebalance_finalized(self, event: GenerationEvent) -> None:
        """Hook for downstream metrics exporters; snapshots read state live."""

    # ------------------------------------------------------------- snapshots
    def snapshot(self) -> dict:
        with self._lock:
            total = self.broker.num_partitions
            covered = sum(1 for owner in self.owners.values() if owner is not None)
            positions = {
                partition: {
                    "fetched": p.fetched,
                    "processed": p.processed,
                    "committed": p.committed,
                    "high_watermark": self.broker.high_watermark(partition),
                    "lag": self.broker.high_watermark(partition) - p.committed,
                    "owner": self.owners[partition],
                }
                for partition, p in self.positions.items()
            }
            return {
                "at": time.monotonic(),
                "generation": (
                    self.rebalance_events[-1].generation
                    if self.rebalance_events
                    else -1
                ),
                "coverage": covered / total if total else 1.0,
                "covered_partitions": covered,
                "total_partitions": total,
                "delivered": self.delivered,
                "duplicates": self.duplicates,
                "group_pause_seconds": self.group_pause_seconds,
                "partition_pause_seconds": dict(self.partition_pause_seconds),
                "positions": positions,
            }
            return {
                "at": time.monotonic(),
                "generation": (
                    self.rebalance_events[-1].generation
                    if self.rebalance_events
                    else -1
                ),
                "coverage": covered / total if total else 1.0,
                "covered_partitions": covered,
                "total_partitions": total,
                "delivered": self.delivered,
                "duplicates": self.duplicates,
                "group_pause_seconds": self.group_pause_seconds,
                "partition_pause_seconds": dict(self.partition_pause_seconds),
                "positions": positions,
            }

    # --------------------------------------------------------------- sampler
    def _sample_loop(self) -> None:
        while True:
            time.sleep(self.sample_interval)
            with self._lock:
                if self._stopped:
                    return
                now = time.monotonic()
                elapsed = now - self._last_sample
                self._last_sample = now

                backlog = {
                    partition: self.broker.high_watermark(partition)
                    > position.processed
                    for partition, position in self.positions.items()
                }
                total_processed = sum(
                    p.processed for p in self.positions.values()
                )
                previous_total = sum(self._last_processed.values())
                any_backlog = any(backlog.values())
                started = previous_total > 0
                if (
                    started
                    and any_backlog
                    and total_processed == previous_total
                ):
                    self.group_pause_seconds += elapsed

                for partition, position in self.positions.items():
                    previous = self._last_processed[partition]
                    if (
                        previous > 0
                        and backlog[partition]
                        and position.processed == previous
                    ):
                        self.partition_pause_seconds[partition] += elapsed
                    self._last_processed[partition] = position.processed

    def stop(self) -> None:
        with self._lock:
            self._stopped = True
        self._sampler.join(timeout=1.0)

    def totals(self) -> tuple[int, int]:
        with self._lock:
            return self.delivered, self.duplicates
