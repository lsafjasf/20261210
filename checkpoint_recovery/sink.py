"""Durable idempotent effect records.

The reference pipeline treats each delivered record and published group as
a deterministic effect.  The effect key is derived from the logical group,
stage and record identity.  SQLite's primary-key transaction makes the
dedup record and the modeled side-effect row commit atomically.
"""

from __future__ import annotations

import sqlite3
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, Optional


@dataclass(frozen=True)
class EffectRecord:
    key: str
    kind: str
    payload: bytes = b""
    group_id: int = 0
    stage_index: int = 0
    sequence: int = 0


class EffectConflict(RuntimeError):
    """The same deterministic key was used with different payloads."""


class DurableEffectSink:
    """SQLite-backed idempotent sink used by the reference pipeline."""

    def __init__(self, path: str | Path, *, timeout: float = 5.0) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.connection = sqlite3.connect(str(self.path), timeout=timeout)
        self.connection.row_factory = sqlite3.Row
        self.connection.execute("PRAGMA synchronous=FULL")
        self.connection.execute("PRAGMA journal_mode=DELETE")
        self.connection.execute("PRAGMA temp_store=MEMORY")
        self.connection.execute(
            """
            CREATE TABLE IF NOT EXISTS effects (
                effect_key TEXT PRIMARY KEY,
                kind TEXT NOT NULL,
                group_id INTEGER NOT NULL,
                stage_index INTEGER NOT NULL,
                sequence_index INTEGER NOT NULL,
                payload BLOB NOT NULL,
                created_at REAL NOT NULL
            )
            """
        )
        self.connection.commit()

    def close(self) -> None:
        self.connection.close()

    def __enter__(self) -> "DurableEffectSink":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()

    def apply_batch(self, effects: Iterable[EffectRecord]) -> int:
        """Apply a stage's effects in one transaction.

        Returns the number of newly inserted keys.  Replayed keys are ignored.
        A conflicting payload for an existing key raises before commit.
        """
        effects = list(effects)
        now = time.time()
        inserted = 0
        try:
            with self.connection:
                for effect in effects:
                    existing = self.connection.execute(
                        "SELECT payload FROM effects WHERE effect_key = ?",
                        (effect.key,),
                    ).fetchone()
                    if existing is not None:
                        if bytes(existing["payload"]) != effect.payload:
                            raise EffectConflict(
                                f"effect key {effect.key!r} has conflicting payload"
                            )
                        continue
                    cursor = self.connection.execute(
                        """
                        INSERT INTO effects (
                            effect_key, kind, group_id, stage_index,
                            sequence_index, payload, created_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            effect.key,
                            effect.kind,
                            effect.group_id,
                            effect.stage_index,
                            effect.sequence,
                            effect.payload,
                            now,
                        ),
                    )
                    inserted += cursor.rowcount if cursor.rowcount > 0 else 0
        except Exception:
            raise
        return inserted

    def count(self, kind: Optional[str] = None) -> int:
        if kind is None:
            row = self.connection.execute("SELECT COUNT(*) AS total FROM effects").fetchone()
        else:
            row = self.connection.execute(
                "SELECT COUNT(*) AS total FROM effects WHERE kind = ?", (kind,)
            ).fetchone()
        return int(row["total"])

    def has_key(self, key: str) -> bool:
        row = self.connection.execute(
            "SELECT 1 AS present FROM effects WHERE effect_key = ?", (key,)
        ).fetchone()
        return row is not None

    def keys_for_group(self, group_id: int) -> list[str]:
        rows = self.connection.execute(
            "SELECT effect_key FROM effects WHERE group_id = ? ORDER BY effect_key",
            (group_id,),
        ).fetchall()
        return [str(row["effect_key"]) for row in rows]

    def file_bytes(self) -> int:
        total = self.path.stat().st_size if self.path.exists() else 0
        for sidecar in (self.path.with_name(self.path.name + "-journal"),):
            if sidecar.exists():
                total += sidecar.stat().st_size
        return total


class InMemoryEffectSink:
    """Test sink that records every dispatch and exposes logical keys."""

    def __init__(self) -> None:
        self.calls: list[EffectRecord] = []
        self.applied_keys: set[str] = set()

    def apply_batch(self, effects: Iterable[EffectRecord]) -> int:
        inserted = 0
        for effect in effects:
            self.calls.append(effect)
            if effect.key not in self.applied_keys:
                self.applied_keys.add(effect.key)
                inserted += 1
        return inserted

    def count(self, kind: Optional[str] = None) -> int:
        if kind is None:
            return len(self.applied_keys)
        return sum(1 for key in self.applied_keys if key.startswith(f"{kind}:"))
