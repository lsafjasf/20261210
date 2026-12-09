"""Authoritative cross-process state and handoff coordinator."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from .contract import (
    ActiveView,
    CompatibilityResult,
    GenerationCompatibilityError,
    GenerationView,
    SEMANTIC_VERSION,
    check_compatibility,
    semantic_key,
)
from .schema import GUARDS_SQL, TABLES_SQL


HANDOFF_BUDGET_SECONDS = 10.0
ROLLBACK_BUDGET_SECONDS = 2.0


class StoreError(RuntimeError):
    """Base error for shared-state operations."""


class AuthorityRejected(StoreError):
    def __init__(self, reason: str, message: str):
        super().__init__(message)
        self.reason = reason


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def _deadline(seconds: float) -> str:
    return (
        datetime.now(timezone.utc) + timedelta(seconds=seconds)
    ).isoformat(timespec="milliseconds")


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _checksum(*parts: object) -> str:
    payload = "\x1f".join("" if part is None else str(part) for part in parts)
    return _sha(payload.encode("utf-8"))


@dataclass(frozen=True)
class WriteResult:
    key: str
    committed: bool
    epoch: int
    semantic_key: str
    seq: int | None = None
    revision: int | None = None
    error: str | None = None
    reason: str | None = None

    @property
    def exit_code(self) -> int:
        if self.committed:
            return 0
        if self.reason == "epoch":
            return 2
        if self.reason == "semantic":
            return 3
        return 4

    def as_dict(self) -> dict[str, Any]:
        return {
            "kind": "committed" if self.committed else "once_rejected",
            "key": self.key,
            "committed": self.committed,
            "epoch": self.epoch,
            "semantic_key": self.semantic_key,
            "seq": self.seq,
            "revision": self.revision,
            "error": self.error,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class HandoffTiming:
    handoff_id: str
    from_epoch: int
    to_epoch: int
    semantic_version: str
    semantic_key: str
    status: str
    compatibility: CompatibilityResult
    prepare_ms: float = 0.0
    cutover_ms: float = 0.0
    verify_ms: float = 0.0
    activation_ms: float = 0.0
    total_ms: float = 0.0
    ledger_watermark: int = 0
    state: dict[str, Any] | None = None


class SharedStateStore:
    """SQLite-backed authority shared by supervisor and worker processes."""

    def __init__(self, path: str | os.PathLike[str]):
        self.path = Path(path)

    def connection(self) -> sqlite3.Connection:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        con = sqlite3.connect(
            str(self.path),
            timeout=5.0,
            isolation_level=None,
            check_same_thread=False,
        )
        con.row_factory = sqlite3.Row
        con.execute("PRAGMA foreign_keys=ON")
        con.execute("PRAGMA busy_timeout=5000")
        return con

    def initialize(
        self,
        *,
        active_epoch: int = 1,
        label: str = "old",
        semantic_version: str = SEMANTIC_VERSION,
        pid: int | None = None,
        reset: bool = False,
    ) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if reset and self.path.exists():
            self.path.unlink()
        key = semantic_key(semantic_version)
        stamp = _now()
        con = self.connection()
        try:
            con.executescript(TABLES_SQL)
            con.executescript(GUARDS_SQL)
            con.execute("BEGIN IMMEDIATE")
            existing = con.execute("SELECT active_epoch FROM meta WHERE id = 1").fetchone()
            if existing is None:
                con.execute(
                    """
                    INSERT INTO meta
                    (id, active_epoch, active_semantic_key, active_semver, phase,
                     current_handoff_id, authority_seq, state_revision, created_at, updated_at)
                    VALUES (1, ?, ?, ?, 'stable', NULL, 1, 0, ?, ?)
                    """,
                    (active_epoch, key, semantic_version, stamp, stamp),
                )
                con.execute(
                    """
                    INSERT INTO generations
                    (epoch, role, semantic_key, semver, pid, label, ready_at, last_heartbeat_at)
                    VALUES (?, 'active', ?, ?, ?, ?, ?, ?)
                    """,
                    (active_epoch, key, semantic_version, pid, label, stamp, stamp),
                )
                con.execute(
                    """
                    INSERT INTO authority_events
                    (handoff_id, event, epoch, semantic_key, at, detail)
                    VALUES (NULL, 'bootstrap', ?, ?, ?, 'old-generation')
                    """,
                    (active_epoch, key, stamp),
                )
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise
        finally:
            con.close()

    def meta(self, con: sqlite3.Connection | None = None) -> dict[str, Any]:
        own = con is None
        con = con or self.connection()
        try:
            row = con.execute("SELECT * FROM meta WHERE id = 1").fetchone()
            if row is None:
                raise StoreError("shared state is not initialized")
            return dict(row)
        finally:
            if own:
                con.close()

    def generation(self, epoch: int, con: sqlite3.Connection | None = None) -> dict[str, Any]:
        own = con is None
        con = con or self.connection()
        try:
            row = con.execute("SELECT * FROM generations WHERE epoch = ?", (epoch,)).fetchone()
            if row is None:
                raise StoreError(f"generation {epoch} is not registered")
            return dict(row)
        finally:
            if own:
                con.close()

    def register_generation(
        self,
        epoch: int,
        *,
        label: str,
        semantic_version: str,
        pid: int | None = None,
        heartbeat: bool = True,
    ) -> None:
        key = semantic_key(semantic_version)
        stamp = _now()
        con = self.connection()
        try:
            con.execute("BEGIN IMMEDIATE")
            con.execute(
                """
                INSERT INTO generations
                (epoch, role, semantic_key, semver, pid, label, ready_at, last_heartbeat_at)
                VALUES (?, 'standby', ?, ?, ?, ?, ?, ?)
                ON CONFLICT(epoch) DO UPDATE SET
                    semantic_key=excluded.semantic_key,
                    semver=excluded.semver,
                    pid=excluded.pid,
                    label=excluded.label,
                    ready_at=excluded.ready_at,
                    last_heartbeat_at=excluded.last_heartbeat_at
                """,
                (epoch, key, semantic_version, pid, label, stamp, stamp),
            )
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise
        finally:
            con.close()
        if heartbeat:
            self.heartbeat(epoch)

    def heartbeat(self, epoch: int) -> None:
        con = self.connection()
        try:
            con.execute(
                "UPDATE generations SET last_heartbeat_at = ? WHERE epoch = ?",
                (_now(), epoch),
            )
        finally:
            con.close()

    def write(
        self,
        key: str,
        value: bytes,
        *,
        epoch: int,
        expected_semantic_version: str = SEMANTIC_VERSION,
        expected_semantic_key: str | None = None,
        handoff_id: str | None = None,
        connection: sqlite3.Connection | None = None,
    ) -> WriteResult:
        """Commit one value only if this process still owns the active epoch.

        Epoch and semantic checks are repeated inside ``BEGIN IMMEDIATE`` and
        are also enforced by SQLite triggers.  The transaction order therefore
        defines one linearization order between writes and cutover.
        """

        expected_key = expected_semantic_key or semantic_key(expected_semantic_version)
        own = connection is None
        con = connection or self.connection()
        try:
            con.execute("BEGIN IMMEDIATE")
            meta = self.meta(con)
            if epoch != meta["active_epoch"]:
                con.execute("ROLLBACK")
                return WriteResult(
                    key=key,
                    committed=False,
                    epoch=epoch,
                    semantic_key=expected_key,
                    reason="epoch",
                    error=f"epoch {epoch} is not active; active epoch is {meta['active_epoch']}",
                )
            if (
                expected_key != meta["active_semantic_key"]
                or expected_semantic_version != meta["active_semver"]
            ):
                con.execute("ROLLBACK")
                return WriteResult(
                    key=key,
                    committed=False,
                    epoch=epoch,
                    semantic_key=expected_key,
                    reason="semantic",
                    error=(
                        f"semantic version {expected_semantic_version} "
                        f"({expected_key[:12]}) does not match active "
                        f"{meta['active_semver']} "
                        f"({meta['active_semantic_key'][:12]})"
                    ),
                )
            value_sha = _sha(value)
            previous = con.execute(
                "SELECT revision FROM records WHERE key = ?", (key,)
            ).fetchone()
            revision = 1 if previous is None else int(previous["revision"]) + 1
            ledger_checksum = _checksum(
                key,
                value_sha,
                revision,
                epoch,
                expected_key,
                meta["authority_seq"],
                handoff_id,
            )
            cursor = con.execute(
                """
                INSERT INTO write_ledger
                (key, value_sha256, revision, writer_epoch, semantic_key,
                 authority_seq, handoff_id, checksum, committed_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    key,
                    value_sha,
                    revision,
                    epoch,
                    expected_key,
                    meta["authority_seq"],
                    handoff_id,
                    ledger_checksum,
                    _now(),
                ),
            )
            seq = int(cursor.lastrowid)
            updated_at = _now()
            record_checksum = _checksum(
                key, value_sha, revision, seq, epoch, expected_key
            )
            con.execute(
                """
                INSERT INTO records
                (key, value, value_sha256, revision, last_seq, writer_epoch,
                 semantic_key, updated_at, checksum)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(key) DO UPDATE SET
                    value=excluded.value,
                    value_sha256=excluded.value_sha256,
                    revision=excluded.revision,
                    last_seq=excluded.last_seq,
                    writer_epoch=excluded.writer_epoch,
                    semantic_key=excluded.semantic_key,
                    updated_at=excluded.updated_at,
                    checksum=excluded.checksum
                """,
                (
                    key,
                    value,
                    value_sha,
                    revision,
                    seq,
                    epoch,
                    expected_key,
                    updated_at,
                    record_checksum,
                ),
            )
            con.execute(
                """
                UPDATE meta SET
                    state_revision = state_revision + 1,
                    updated_at = ?
                WHERE id = 1
                """,
                (updated_at,),
            )
            con.execute("COMMIT")
            return WriteResult(
                key=key,
                committed=True,
                epoch=epoch,
                semantic_key=expected_key,
                seq=seq,
                revision=revision,
            )
        except Exception:
            try:
                con.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            if own:
                con.close()

    def read(self, key: str) -> dict[str, Any] | None:
        con = self.connection()
        try:
            row = con.execute("SELECT * FROM records WHERE key = ?", (key,)).fetchone()
            return dict(row) if row is not None else None
        finally:
            con.close()

    def ledger_watermark(self) -> int:
        con = self.connection()
        try:
            row = con.execute(
                "SELECT COALESCE(MAX(seq), 0) AS seq FROM write_ledger"
            ).fetchone()
            return int(row["seq"])
        finally:
            con.close()

    def count_records(self) -> int:
        con = self.connection()
        try:
            row = con.execute("SELECT COUNT(*) AS n FROM records").fetchone()
            return int(row["n"])
        finally:
            con.close()

    def count_ledger(self) -> int:
        con = self.connection()
        try:
            row = con.execute("SELECT COUNT(*) AS n FROM write_ledger").fetchone()
            return int(row["n"])
        finally:
            con.close()

    def verify_state(
        self,
        *,
        expected_epoch: int | None = None,
        forbidden_key_prefix: str = "chaos:",
    ) -> dict[str, Any]:
        """Validate data and authority lineage without mutating state."""

        started = time.perf_counter()
        errors: list[str] = []
        authority_mismatches = 0
        forbidden_records = 0
        digest = hashlib.sha256()
        record_count = 0
        value_bytes = 0
        con = self.connection()
        try:
            con.execute("BEGIN")
            meta = self.meta(con)
            generations = {
                int(row["epoch"]): dict(row)
                for row in con.execute("SELECT * FROM generations").fetchall()
            }
            if expected_epoch is not None and meta["active_epoch"] != expected_epoch:
                errors.append(
                    f"active epoch {meta['active_epoch']} != expected {expected_epoch}"
                )
            rows = con.execute("SELECT * FROM records ORDER BY key").fetchall()
            for row in rows:
                record_count += 1
                value_bytes += len(row["value"])
                key = row["key"]
                if key.startswith(forbidden_key_prefix):
                    forbidden_records += 1
                generation = generations.get(int(row["writer_epoch"]))
                if (
                    generation is None
                    or generation["semantic_key"] != row["semantic_key"]
                    or row["semantic_key"] != meta["active_semantic_key"]
                ):
                    authority_mismatches += 1
                if _sha(row["value"]) != row["value_sha256"]:
                    errors.append(f"value sha mismatch: {key}")
                expected = _checksum(
                    key,
                    row["value_sha256"],
                    row["revision"],
                    row["last_seq"],
                    row["writer_epoch"],
                    row["semantic_key"],
                )
                if expected != row["checksum"]:
                    errors.append(f"record checksum mismatch: {key}")
                digest.update(
                    f"{key}\0{row['checksum']}\0{row['last_seq']}\n".encode("utf-8")
                )
            ledger_rows = con.execute(
                "SELECT * FROM write_ledger ORDER BY seq"
            ).fetchall()
            ledger_count = len(ledger_rows)
            for row in ledger_rows:
                expected = _checksum(
                    row["key"],
                    row["value_sha256"],
                    row["revision"],
                    row["writer_epoch"],
                    row["semantic_key"],
                    row["authority_seq"],
                    row["handoff_id"],
                )
                if expected != row["checksum"]:
                    errors.append(f"ledger checksum mismatch: seq={row['seq']}")
                digest.update(
                    f"L{row['seq']}\0{row['checksum']}\n".encode("utf-8")
                )
            integrity_row = con.execute("PRAGMA integrity_check").fetchone()
            integrity = integrity_row[0] if integrity_row else "unknown"
            if integrity != "ok":
                errors.append(f"sqlite integrity: {integrity}")
            con.execute("COMMIT")
        finally:
            con.close()
        elapsed_ms = (time.perf_counter() - started) * 1000.0
        return {
            "ok": not errors
            and authority_mismatches == 0
            and forbidden_records == 0
            and integrity == "ok",
            "integrity": integrity,
            "records": record_count,
            "ledger_rows": ledger_count,
            "value_bytes": value_bytes,
            "authority_mismatches": authority_mismatches,
            "forbidden_records": forbidden_records,
            "digest": digest.hexdigest(),
            "errors": errors[:20],
            "verify_ms": round(elapsed_ms, 3),
        }

    def _compatibility_locked(
        self,
        con: sqlite3.Connection,
        from_epoch: int,
        to_epoch: int,
        *,
        expected_semantic_version: str | None = None,
        expected_semantic_key: str | None = None,
    ) -> CompatibilityResult:
        meta = self.meta(con)
        old = self.generation(from_epoch, con)
        new = self.generation(to_epoch, con)
        active = ActiveView(
            epoch=int(meta["active_epoch"]),
            semantic_version=meta["active_semver"],
            semantic_key=meta["active_semantic_key"],
        )
        old_view = GenerationView(
            epoch=int(old["epoch"]),
            semantic_version=old["semver"],
            semantic_key=old["semantic_key"],
        )
        new_view = GenerationView(
            epoch=int(new["epoch"]),
            semantic_version=new["semver"],
            semantic_key=new["semantic_key"],
        )
        return check_compatibility(
            active,
            old_view,
            new_view,
            expected_semantic_version=expected_semantic_version,
            expected_semantic_key=expected_semantic_key,
        )

    def compatibility(
        self,
        from_epoch: int,
        to_epoch: int,
        *,
        expected_semantic_version: str | None = None,
        expected_semantic_key: str | None = None,
    ) -> CompatibilityResult:
        """Read-only compatibility check usable by any process at any step."""

        con = self.connection()
        try:
            return self._compatibility_locked(
                con,
                from_epoch,
                to_epoch,
                expected_semantic_version=expected_semantic_version,
                expected_semantic_key=expected_semantic_key,
            )
        finally:
            con.close()

    def prepare_handoff(
        self,
        from_epoch: int,
        to_epoch: int,
        *,
        expected_semantic_version: str | None = None,
        expected_semantic_key: str | None = None,
        handoff_id: str | None = None,
        require_ready: bool = False,
        ready_within_seconds: float = 5.0,
    ) -> HandoffTiming:
        started = time.perf_counter()
        con = self.connection()
        try:
            con.execute("BEGIN IMMEDIATE")
            meta = self.meta(con)
            result = self._compatibility_locked(
                con,
                from_epoch,
                to_epoch,
                expected_semantic_version=expected_semantic_version,
                expected_semantic_key=expected_semantic_key,
            )
            if not result.ok:
                con.execute("ROLLBACK")
                raise GenerationCompatibilityError(result)
            if require_ready:
                new_row = self.generation(to_epoch, con)
                try:
                    heartbeat_at = datetime.fromisoformat(
                        new_row["last_heartbeat_at"]
                    )
                except ValueError:
                    heartbeat_at = None
                age = (
                    (datetime.now(timezone.utc) - heartbeat_at).total_seconds()
                    if heartbeat_at is not None
                    else float("inf")
                )
                if age > ready_within_seconds:
                    con.execute("ROLLBACK")
                    raise StoreError(
                        f"generation {to_epoch} heartbeat is stale: {age:.2f}s"
                    )
            stamp = _now()
            if handoff_id is None:
                count = con.execute("SELECT COUNT(*) FROM handoffs").fetchone()[0]
                handoff_id = f"h-handoff-{count + 1:04d}"
            con.execute(
                """
                INSERT INTO handoffs
                (handoff_id, from_epoch, to_epoch, semantic_key, semver, status,
                 reason, created_at, prepared_at, cutover_at, committed_at,
                 rolled_back_at, deadline_at, timing_json)
                VALUES (?, ?, ?, ?, ?, 'prepared', NULL, ?, ?, NULL, NULL,
                        NULL, ?, NULL)
                """,
                (
                    handoff_id,
                    from_epoch,
                    to_epoch,
                    result.semantic_key,
                    result.semantic_version,
                    stamp,
                    stamp,
                    _deadline(HANDOFF_BUDGET_SECONDS),
                ),
            )
            con.execute(
                """
                INSERT INTO authority_events
                (handoff_id, event, epoch, semantic_key, at, detail)
                VALUES (?, 'prepare', ?, ?, ?, 'compatibility verified')
                """,
                (handoff_id, from_epoch, result.semantic_key, stamp),
            )
            con.execute("COMMIT")
        except Exception:
            try:
                con.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            con.close()
        prepare_ms = (time.perf_counter() - started) * 1000.0
        return HandoffTiming(
            handoff_id=handoff_id,
            from_epoch=from_epoch,
            to_epoch=to_epoch,
            semantic_version=result.semantic_version,
            semantic_key=result.semantic_key,
            status="prepared",
            compatibility=result,
            prepare_ms=round(prepare_ms, 3),
            ledger_watermark=self.ledger_watermark(),
            total_ms=round(prepare_ms, 3),
        )

    def _handoff_row(
        self, handoff_id: str, con: sqlite3.Connection
    ) -> dict[str, Any]:
        row = con.execute(
            "SELECT * FROM handoffs WHERE handoff_id = ?", (handoff_id,)
        ).fetchone()
        if row is None:
            raise StoreError(f"handoff {handoff_id} does not exist")
        return dict(row)

    def cutover(self, handoff_id: str) -> HandoffTiming:
        started = time.perf_counter()
        con = self.connection()
        try:
            con.execute("BEGIN IMMEDIATE")
            handoff = self._handoff_row(handoff_id, con)
            if handoff["status"] == "cutover":
                result = self._compatibility_locked(
                    con, handoff["from_epoch"], handoff["to_epoch"]
                )
                con.execute("COMMIT")
            else:
                if handoff["status"] not in {"prepared", "rolled_back"}:
                    raise StoreError(
                        f"handoff {handoff_id} is not cutover-ready: {handoff['status']}"
                    )
                result = self._compatibility_locked(
                    con, handoff["from_epoch"], handoff["to_epoch"]
                )
                if not result.ok:
                    con.execute("ROLLBACK")
                    raise GenerationCompatibilityError(result)
                now = datetime.now(timezone.utc)
                deadline = datetime.fromisoformat(handoff["deadline_at"])
                if now > deadline:
                    con.execute("ROLLBACK")
                    raise StoreError(f"handoff {handoff_id} missed its deadline")
                stamp = _now()
                meta = self.meta(con)
                con.execute(
                    """
                    UPDATE meta SET
                        active_epoch = ?,
                        active_semantic_key = ?,
                        active_semver = ?,
                        phase = 'cutover',
                        current_handoff_id = ?,
                        authority_seq = authority_seq + 1,
                        state_revision = state_revision + 1,
                        updated_at = ?
                    WHERE id = 1
                    """,
                    (
                        handoff["to_epoch"],
                        result.semantic_key,
                        result.semantic_version,
                        handoff_id,
                        stamp,
                    ),
                )
                con.execute(
                    "UPDATE generations SET role = 'standby' WHERE epoch = ?",
                    (handoff["from_epoch"],),
                )
                con.execute(
                    "UPDATE generations SET role = 'active' WHERE epoch = ?",
                    (handoff["to_epoch"],),
                )
                con.execute(
                    """
                    UPDATE handoffs SET status = 'cutover', cutover_at = ?
                    WHERE handoff_id = ?
                    """,
                    (stamp, handoff_id),
                )
                con.execute(
                    """
                    INSERT INTO authority_events
                    (handoff_id, event, epoch, semantic_key, at, detail)
                    VALUES (?, 'cutover', ?, ?, ?, 'linearization point')
                    """,
                    (handoff_id, handoff["to_epoch"], result.semantic_key, stamp),
                )
                con.execute("COMMIT")
        except Exception:
            try:
                con.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            con.close()
        cutover_ms = (time.perf_counter() - started) * 1000.0
        handoff = self.handoff(handoff_id)
        return HandoffTiming(
            handoff_id=handoff_id,
            from_epoch=handoff["from_epoch"],
            to_epoch=handoff["to_epoch"],
            semantic_version=handoff["semver"],
            semantic_key=handoff["semantic_key"],
            status=handoff["status"],
            compatibility=result,
            cutover_ms=round(cutover_ms, 3),
            ledger_watermark=self.ledger_watermark(),
            total_ms=round(cutover_ms, 3),
        )

    def handoff(self, handoff_id: str) -> dict[str, Any]:
        con = self.connection()
        try:
            return self._handoff_row(handoff_id, con)
        finally:
            con.close()

    def _elapsed_since(self, stamp: str) -> float:
        try:
            started = datetime.fromisoformat(stamp)
        except ValueError:
            return 0.0
        return (datetime.now(timezone.utc) - started).total_seconds() * 1000.0

    def commit_handoff(
        self,
        handoff_id: str,
        *,
        state: dict[str, Any] | None = None,
        verify: bool = True,
    ) -> HandoffTiming:
        started = time.perf_counter()
        handoff = self.handoff(handoff_id)
        if verify:
            state = self.verify_state(expected_epoch=handoff["to_epoch"])
            if not state["ok"]:
                raise StoreError(
                    "state verification failed: " + "; ".join(state["errors"])
                )
        con = self.connection()
        try:
            con.execute("BEGIN IMMEDIATE")
            meta = self.meta(con)
            row = self._handoff_row(handoff_id, con)
            if row["status"] == "committed":
                result = self._compatibility_locked(
                    con, row["from_epoch"], row["to_epoch"]
                )
                con.execute("COMMIT")
            else:
                if row["status"] != "cutover":
                    raise StoreError(
                        f"handoff {handoff_id} is not committable: {row['status']}"
                    )
                total_ms = self._elapsed_since(row["created_at"])
                if total_ms > HANDOFF_BUDGET_SECONDS * 1000.0:
                    raise StoreError(
                        f"handoff {handoff_id} exceeded its "
                        f"{HANDOFF_BUDGET_SECONDS:.0f}s budget"
                    )
                if int(meta["active_epoch"]) != int(row["to_epoch"]):
                    raise StoreError(
                        f"active epoch {meta['active_epoch']} != target {row['to_epoch']}"
                    )
                if row["semantic_key"] != meta["active_semantic_key"]:
                    con.execute("ROLLBACK")
                    raise StoreError("handoff semantic key no longer matches authority")
                result = check_compatibility(
                    ActiveView(
                        meta["active_epoch"],
                        meta["active_semver"],
                        meta["active_semantic_key"],
                    ),
                    GenerationView(
                        row["from_epoch"],
                        row["semver"],
                        row["semantic_key"],
                    ),
                    GenerationView(
                        row["to_epoch"],
                        meta["active_semver"],
                        meta["active_semantic_key"],
                    ),
                )
                stamp = _now()
                timing = {
                    "prepare_ms": 0.0,
                    "cutover_ms": 0.0,
                    "verify_ms": (state or {}).get("verify_ms", 0.0),
                    "total_ms": round(total_ms, 3),
                    "activation_ledger_seq": self.ledger_watermark(),
                }
                con.execute(
                    """
                    UPDATE meta SET
                        phase = 'stable',
                        current_handoff_id = ?,
                        state_revision = state_revision + 1,
                        updated_at = ?
                    WHERE id = 1
                    """,
                    (handoff_id, stamp),
                )
                con.execute(
                    """
                    UPDATE handoffs SET
                        status = 'committed',
                        committed_at = ?,
                        timing_json = ?
                    WHERE handoff_id = ?
                    """,
                    (stamp, json.dumps(timing, sort_keys=True), handoff_id),
                )
                con.execute(
                    """
                    INSERT INTO authority_events
                    (handoff_id, event, epoch, semantic_key, at, detail)
                    VALUES (?, 'commit', ?, ?, ?, 'new generation verified')
                    """,
                    (
                        handoff_id,
                        row["to_epoch"],
                        row["semantic_key"],
                        stamp,
                    ),
                )
                con.execute("COMMIT")
        except Exception:
            try:
                con.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            con.close()
        commit_ms = (time.perf_counter() - started) * 1000.0
        final = self.handoff(handoff_id)
        return HandoffTiming(
            handoff_id=handoff_id,
            from_epoch=final["from_epoch"],
            to_epoch=final["to_epoch"],
            semantic_version=final["semver"],
            semantic_key=final["semantic_key"],
            status=final["status"],
            compatibility=result,
            verify_ms=float((state or {}).get("verify_ms", 0.0)),
            activation_ms=round(commit_ms, 3),
            total_ms=self._elapsed_since(final["created_at"]),
            ledger_watermark=self.ledger_watermark(),
            state=state,
        )

    def rollback(
        self,
        handoff_id: str,
        *,
        reason: str = "operator rollback",
    ) -> dict[str, Any]:
        """Atomically return write authority to the previous generation."""

        started = time.perf_counter()
        con = self.connection()
        try:
            con.execute("BEGIN IMMEDIATE")
            row = self._handoff_row(handoff_id, con)
            meta = self.meta(con)
            if row["semantic_key"] != meta["active_semantic_key"]:
                con.execute("ROLLBACK")
                raise StoreError("rollback would cross a semantic boundary")
            if row["status"] == "rolled_back" and int(meta["active_epoch"]) == int(
                row["from_epoch"]
            ):
                con.execute("COMMIT")
            else:
                if row["status"] not in {"prepared", "cutover", "committed"}:
                    raise StoreError(
                        f"handoff {handoff_id} is not rollback-ready: {row['status']}"
                    )
                watermark = self.ledger_watermark()
                stamp = _now()
                con.execute(
                    """
                    UPDATE meta SET
                        active_epoch = ?,
                        active_semantic_key = ?,
                        active_semver = ?,
                        phase = 'stable',
                        current_handoff_id = ?,
                        authority_seq = authority_seq + 1,
                        state_revision = state_revision + 1,
                        updated_at = ?
                    WHERE id = 1
                    """,
                    (
                        row["from_epoch"],
                        row["semantic_key"],
                        row["semver"],
                        handoff_id,
                        stamp,
                    ),
                )
                con.execute(
                    "UPDATE generations SET role = 'active' WHERE epoch = ?",
                    (row["from_epoch"],),
                )
                con.execute(
                    "UPDATE generations SET role = 'standby' WHERE epoch = ?",
                    (row["to_epoch"],),
                )
                timing = {
                    "rollback_ms": round(
                        (time.perf_counter() - started) * 1000.0, 3
                    ),
                    "ledger_watermark": watermark,
                    "resume_seq": watermark + 32,
                }
                con.execute(
                    """
                    UPDATE handoffs SET
                        status = 'rolled_back',
                        reason = ?,
                        rolled_back_at = ?,
                        timing_json = ?
                    WHERE handoff_id = ?
                    """,
                    (
                        reason,
                        stamp,
                        json.dumps(timing, sort_keys=True),
                        handoff_id,
                    ),
                )
                con.execute(
                    """
                    INSERT INTO authority_events
                    (handoff_id, event, epoch, semantic_key, at, detail)
                    VALUES (?, 'rollback', ?, ?, ?, ?)
                    """,
                    (handoff_id, row["from_epoch"], row["semantic_key"], stamp, reason),
                )
                con.execute("COMMIT")
        except Exception:
            try:
                con.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            con.close()
        elapsed_ms = (time.perf_counter() - started) * 1000.0
        meta = self.meta()
        return {
            "handoff_id": handoff_id,
            "active_epoch": meta["active_epoch"],
            "authority_seq": meta["authority_seq"],
            "elapsed_ms": round(elapsed_ms, 3),
            "ledger_watermark": self.ledger_watermark(),
            "resume_seq": self.ledger_watermark() + 32,
        }


Coordinator = SharedStateStore
HandoffCoordinator = SharedStateStore
Store = SharedStateStore
