"""SQLite schema for the authoritative shared state.

The database itself is the cross-process coordination point.  Guards are
implemented as triggers so a buggy, stale or malicious worker cannot bypass
the authority check merely by skipping the Python API.
"""

from __future__ import annotations


TABLES_SQL = r"""
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
PRAGMA foreign_keys=ON;
PRAGMA busy_timeout=5000;

CREATE TABLE IF NOT EXISTS meta (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    active_epoch INTEGER NOT NULL,
    active_semantic_key TEXT NOT NULL,
    active_semver TEXT NOT NULL,
    phase TEXT NOT NULL,
    current_handoff_id TEXT,
    authority_seq INTEGER NOT NULL DEFAULT 1,
    state_revision INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS generations (
    epoch INTEGER PRIMARY KEY,
    role TEXT NOT NULL,
    semantic_key TEXT NOT NULL,
    semver TEXT NOT NULL,
    pid INTEGER,
    label TEXT NOT NULL,
    ready_at TEXT NOT NULL,
    last_heartbeat_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS handoffs (
    handoff_id TEXT PRIMARY KEY,
    from_epoch INTEGER NOT NULL,
    to_epoch INTEGER NOT NULL,
    semantic_key TEXT NOT NULL,
    semver TEXT NOT NULL,
    status TEXT NOT NULL,
    reason TEXT,
    created_at TEXT NOT NULL,
    prepared_at TEXT,
    cutover_at TEXT,
    committed_at TEXT,
    rolled_back_at TEXT,
    deadline_at TEXT NOT NULL,
    timing_json TEXT
);

CREATE TABLE IF NOT EXISTS records (
    key TEXT PRIMARY KEY,
    value BLOB NOT NULL,
    value_sha256 TEXT NOT NULL,
    revision INTEGER NOT NULL,
    last_seq INTEGER NOT NULL,
    writer_epoch INTEGER NOT NULL,
    semantic_key TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    checksum TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS write_ledger (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    key TEXT NOT NULL,
    value_sha256 TEXT NOT NULL,
    revision INTEGER NOT NULL,
    writer_epoch INTEGER NOT NULL,
    semantic_key TEXT NOT NULL,
    authority_seq INTEGER NOT NULL,
    handoff_id TEXT,
    checksum TEXT NOT NULL,
    committed_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS authority_events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    handoff_id TEXT,
    event TEXT NOT NULL,
    epoch INTEGER NOT NULL,
    semantic_key TEXT NOT NULL,
    at TEXT NOT NULL,
    detail TEXT
);

CREATE INDEX IF NOT EXISTS idx_ledger_epoch ON write_ledger(writer_epoch, seq);
CREATE INDEX IF NOT EXISTS idx_ledger_key ON write_ledger(key, seq);
"""


GUARDS_SQL = r"""
CREATE TRIGGER IF NOT EXISTS trg_ledger_authority_guard
BEFORE INSERT ON write_ledger
BEGIN
    SELECT RAISE(ABORT,
        'authority guard: writer epoch or semantic version is not active')
    WHERE NEW.writer_epoch <> (SELECT active_epoch FROM meta WHERE id = 1)
       OR NEW.semantic_key <> (SELECT active_semantic_key FROM meta WHERE id = 1)
       OR NEW.authority_seq <> (SELECT authority_seq FROM meta WHERE id = 1);
END;

CREATE TRIGGER IF NOT EXISTS trg_ledger_append_only_update
BEFORE UPDATE ON write_ledger
BEGIN
    SELECT RAISE(ABORT, 'write ledger is append-only');
END;

CREATE TRIGGER IF NOT EXISTS trg_ledger_append_only_delete
BEFORE DELETE ON write_ledger
BEGIN
    SELECT RAISE(ABORT, 'write ledger is append-only');
END;

CREATE TRIGGER IF NOT EXISTS trg_records_lineage_guard
BEFORE INSERT ON records
BEGIN
    SELECT RAISE(ABORT,
        'record guard: missing or mismatched ledger lineage')
    WHERE NOT EXISTS (
        SELECT 1 FROM write_ledger
        WHERE seq = NEW.last_seq
          AND key = NEW.key
          AND value_sha256 = NEW.value_sha256
          AND revision = NEW.revision
          AND writer_epoch = NEW.writer_epoch
          AND semantic_key = NEW.semantic_key
    );
END;

CREATE TRIGGER IF NOT EXISTS trg_records_lineage_guard_update
BEFORE UPDATE ON records
BEGIN
    SELECT RAISE(ABORT,
        'record guard: missing or mismatched ledger lineage')
    WHERE NOT EXISTS (
        SELECT 1 FROM write_ledger
        WHERE seq = NEW.last_seq
          AND key = NEW.key
          AND value_sha256 = NEW.value_sha256
          AND revision = NEW.revision
          AND writer_epoch = NEW.writer_epoch
          AND semantic_key = NEW.semantic_key
    );
END;
"""
