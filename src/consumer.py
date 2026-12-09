"""Simulated consumer: fetch-process-commit loop with failure injection."""

from __future__ import annotations

import random
from dataclasses import dataclass, field

from .coordinator import TakeoverCoordinator


@dataclass
class Metrics:
    deliveries: int = 0
    duplicates: int = 0
    commits: int = 0
    crashes: int = 0
    position_trace: list[int] = field(default_factory=list)
    delivered_offsets: set[int] = field(default_factory=set)

    @property
    def duplicate_rate(self) -> float:
        return self.duplicates / self.deliveries if self.deliveries else 0.0


class SimulatedConsumer:
    """Consumes a partition log, committing through the coordinator.

    A crash may hit after processing a batch but before its commit
    lands; the in-flight batch is then redelivered after restart,
    which is the only source of duplicates. The in-flight window is
    bounded by `batch_size`.
    """

    def __init__(
        self,
        coordinator: TakeoverCoordinator,
        log_size: int,
        batch_size: int = 500,
        crash_probability: float = 0.0,
        seed: int = 0,
    ):
        self.coordinator = coordinator
        self.log_size = log_size
        self.batch_size = batch_size
        self.crash_probability = crash_probability
        self.rng = random.Random(seed)
        self.metrics = Metrics()
        self._fetch_offset = coordinator.query().offset

    def _deliver(self, offset: int) -> None:
        self.metrics.deliveries += 1
        if offset in self.metrics.delivered_offsets:
            self.metrics.duplicates += 1
        else:
            self.metrics.delivered_offsets.add(offset)

    def run_until(self, target_offset: int, max_iterations: int = 1_000_000) -> None:
        iterations = 0
        while self._fetch_offset < min(target_offset, self.log_size):
            iterations += 1
            if iterations > max_iterations:
                raise RuntimeError("consumer made no progress")
            batch_end = min(self._fetch_offset + self.batch_size, target_offset, self.log_size)
            crashed = self.rng.random() < self.crash_probability
            if crashed:
                self.metrics.crashes += 1
                for offset in range(self._fetch_offset, batch_end):
                    self._deliver(offset)
                # Crash before commit: redeliver the whole in-flight batch.
                continue
            for offset in range(self._fetch_offset, batch_end):
                self._deliver(offset)
            consumed = batch_end - self._fetch_offset
            position = self.coordinator.commit(
                new_offset=batch_end, consumed=consumed, expected=self._fetch_offset
            )
            self.metrics.commits += 1
            self.metrics.position_trace.append(position.offset)
            self._fetch_offset = position.offset
