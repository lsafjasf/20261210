"""Durable exactly-once delivery log backed by SQLite.

The same SQLite transaction records the delivery side effect and the
deduplication marker.  If the process crashes at any point, replaying the
batch after restart either finds the message already committed (side effect
durably stored, delivery skipped) or finds nothing (side effect rolled back,
delivery retried).  Healthy messages therefore have zero loss and zero
duplicate side effects across restarts.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Callable, Iterable
from dataclasses import dataclass


class DeliverySink:
    """Interface a side-effect sink must implement.

    Implementations run inside the deduplication transaction and should only
    touch the same database (or another resource that joins the transaction)
    so that commit/rollback keeps the side effect and the dedupe marker atomic.
    """

    def deliver(self, conn: sqlite3.Connection, message_id: str, payload: bytes) -> None:
        raise NotImplementedError


class SqlitePayloadSink(DeliverySink):
    """Default sink: stores delivered payloads in the dedupe database.

    Writing into the same connection/transaction as the dedupe marker gives
    crash-safe exactly-once semantics with no extra infrastructure.
    """

    def __init__(self, table: str = "delivered_payload") -> None:
        self.table = table

    def deliver(self, conn: sqlite3.Connection, message_id: str, payload: bytes) -> None:
        conn.execute(
            f"INSERT INTO {self.table}(message_id, payload) VALUES (?, ?)",
            (message_id, payload),
        )


@dataclass(slots=True)
class DeliveryReport:
    """Counters for one :meth:`DedupeLog.deliver_batch` call."""

    delivered: int = 0
    duplicates: int = 0


class DedupeLog:
    """Transactional exactly-once message log."""

    def __init__(self, path: str = ":memory:", *, durable: bool = True) -> None:
        self.path = path
        self._conn = sqlite3.connect(path)
        self._conn.execute("PRAGMA journal_mode=WAL")
        # FULL forces an fsync on every commit; required for crash safety.
        self._conn.execute(
            "PRAGMA synchronous=FULL" if durable else "PRAGMA synchronous=NORMAL"
        )
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._create_schema()

    def _create_schema(self) -> None:
        self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS delivered (
                message_id TEXT PRIMARY KEY,
                delivered_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS delivered_payload (
                message_id TEXT PRIMARY KEY,
                payload BLOB NOT NULL
            );
            CREATE TABLE IF NOT EXISTS pending_repair (
                batch_id TEXT NOT NULL,
                block_index INTEGER NOT NULL,
                block_size INTEGER NOT NULL,
                message_ids TEXT NOT NULL,
                PRIMARY KEY(batch_id, block_index)
            );
            """
        )
        self._conn.commit()

    def close(self) -> None:
        self._conn.close()

    def __enter__(self) -> "DedupeLog":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def seen(self, message_id: str) -> bool:
        row = self._conn.execute(
            "SELECT 1 FROM delivered WHERE message_id = ?", (message_id,)
        ).fetchone()
        return row is not None

    def delivered_count(self) -> int:
        return self._conn.execute("SELECT COUNT(*) FROM delivered").fetchone()[0]

    def get_payload(self, message_id: str) -> bytes | None:
        row = self._conn.execute(
            "SELECT payload FROM delivered_payload WHERE message_id = ?",
            (message_id,),
        ).fetchone()
        return None if row is None else row[0]

    def deliver_one(
        self, message_id: str, payload: bytes, sink: DeliverySink
    ) -> bool:
        """Deliver one message transactionally; return True if newly stored."""
        return self.deliver_batch([(message_id, payload)], sink).delivered == 1

    def deliver_batch(
        self,
        messages: Iterable[tuple[str, bytes]],
        sink: DeliverySink,
        *,
        clock: Callable[[], float] | None = None,
    ) -> DeliveryReport:
        """Deliver a group of messages in one transaction.

        Already-seen messages are skipped without invoking the sink, so
        replays and retransmission storms cannot create duplicate effects.
        Either every new message in the group commits together or none do.
        """
        import time

        now = (clock or time.time)()
        report = DeliveryReport()
        with self._conn:  # commits on success, rolls back on exception
            for message_id, payload in messages:
                exists = self._conn.execute(
                    "SELECT 1 FROM delivered WHERE message_id = ?", (message_id,)
                ).fetchone()
                if exists is not None:
                    report.duplicates += 1
                    continue
                # Marker first so any sink table that references it stays
                # valid; both rows still commit or roll back together.
                self._conn.execute(
                    "INSERT INTO delivered(message_id, delivered_at) VALUES (?, ?)",
                    (message_id, now),
                )
                sink.deliver(self._conn, message_id, payload)
                report.delivered += 1
        return report

    def save_pending_blocks(
        self,
        batch_id: str,
        block_size: int,
        blocks: dict[int, list[str]],
    ) -> None:
        """Persist the blocks of a batch that still await repair.

        The saved rows are enough to rebuild a mergeable batch view after a
        process restart without retaining the original wire bytes.
        """
        import json

        with self._conn:
            self._conn.execute(
                "DELETE FROM pending_repair WHERE batch_id = ?", (batch_id,)
            )
            self._conn.executemany(
                """
                INSERT INTO pending_repair(
                    batch_id, block_index, block_size, message_ids
                ) VALUES (?, ?, ?, ?)
                """,
                [
                    (batch_id, index, block_size, json.dumps(ids))
                    for index, ids in sorted(blocks.items())
                ],
            )

    def clear_pending_repair(self, batch_id: str) -> None:
        with self._conn:
            self._conn.execute(
                "DELETE FROM pending_repair WHERE batch_id = ?", (batch_id,)
            )

    def load_pending_blocks(self) -> dict[str, tuple[int, dict[int, list[str]]]]:
        import json

        rows = self._conn.execute(
            "SELECT batch_id, block_index, block_size, message_ids "
            "FROM pending_repair ORDER BY batch_id, block_index"
        ).fetchall()
        out: dict[str, tuple[int, dict[int, list[str]]]] = {}
        for batch_id, block_index, block_size, raw_ids in rows:
            _, blocks = out.setdefault((batch_id), (block_size, {}))
            blocks[block_index] = json.loads(raw_ids)
        return out
