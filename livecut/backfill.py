"""Backfill: copy pre-existing source data into the target stores.

Runs while the frontdoor is already in dual-write mode. DB rows are
applied conditionally (revision-checked) so a backfill row that races a
newer frontdoor dual-write loses, never silently overwriting it. MQ
messages are republished idempotently by msg_id. The scan is batched so
the budget (300s extension cap) is measurable.
"""

from __future__ import annotations

import time
from dataclasses import dataclass

from .stores import SimulatedDB, SimulatedMQ


@dataclass
class BackfillReport:
    elapsed_seconds: float = 0.0
    db_scanned: int = 0
    mq_scanned: int = 0
    db_conflicts: int = 0  # rows where a newer revision already existed
    completed: bool = False
    extension_seconds: float = 0.0


class Backfill:
    def __init__(
        self,
        source_db: SimulatedDB,
        target_db: SimulatedDB,
        source_mq: SimulatedMQ,
        target_mq: SimulatedMQ,
        batch_size: int = 1000,
    ):
        self.source_db = source_db
        self.target_db = target_db
        self.source_mq = source_mq
        self.target_mq = target_mq
        self.batch_size = batch_size

    def run(self) -> BackfillReport:
        report = BackfillReport()
        start = time.monotonic()

        rows = self.source_db.scan()
        for offset in range(0, len(rows), self.batch_size):
            for row in rows[offset : offset + self.batch_size]:
                applied = self.target_db.put(
                    row.pk, row.value, row.revision, origin="backfill"
                )
                if not applied:
                    report.db_conflicts += 1
                report.db_scanned += 1

        for msg in self.source_mq.drain():
            self.target_mq.publish(msg.msg_id, msg.payload, msg.revision)
            report.mq_scanned += 1

        report.elapsed_seconds = time.monotonic() - start
        report.extension_seconds = report.elapsed_seconds
        report.completed = True
        return report
