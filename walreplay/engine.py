"""Out-of-order replay engine with deterministic last-writer-wins state."""

from __future__ import annotations

import base64
import hashlib
import json
from dataclasses import dataclass, field
from pathlib import Path

from .format import record_digest
from .types import WalRecord


@dataclass(slots=True)
class StateEntry:
    lsn: int
    digest: str
    value: bytes


@dataclass(slots=True)
class ReplayStats:
    applied: int = 0
    duplicates: int = 0
    conflicts: int = 0
    ignored_older: int = 0
    frames: int = 0

    def to_dict(self) -> dict[str, int]:
        return {
            "applied": self.applied,
            "duplicates": self.duplicates,
            "conflicts": self.conflicts,
            "ignored_older": self.ignored_older,
            "frames": self.frames,
        }


@dataclass(slots=True)
class ReplayEngine:
    """Apply records in any arrival order and reach one canonical state.

    Every key stores the record with the greatest LSN.  Records with the same
    LSN are idempotent when their payloads match.  Conflicting records at one
    LSN are resolved by the lexicographically smallest payload digest, so the
    choice does not depend on arrival order or restart placement.
    """

    state: dict[bytes, StateEntry] = field(default_factory=dict)
    seen: dict[int, WalRecord] = field(default_factory=dict)
    stats: ReplayStats = field(default_factory=ReplayStats)

    def _set_key(self, record: WalRecord, digest: str) -> None:
        current = self.state.get(record.key)
        if current is not None and current.lsn > record.lsn:
            self.stats.ignored_older += 1
            return
        self.state[record.key] = StateEntry(record.lsn, digest, record.value)

    def _drop_key_version(self, record: WalRecord, digest: str) -> None:
        current = self.state.get(record.key)
        if current is not None and current.lsn == record.lsn and current.digest == digest:
            del self.state[record.key]

    def apply(self, record: WalRecord) -> str:
        self.stats.frames += 1
        digest = record_digest(record)
        previous = self.seen.get(record.lsn)
        if previous is None:
            self.seen[record.lsn] = record
            self._set_key(record, digest)
            self.stats.applied += 1
            return "applied"

        previous_digest = record_digest(previous)
        if previous_digest == digest:
            self.stats.duplicates += 1
            return "duplicate"

        self.stats.conflicts += 1
        canonical = min((previous, record), key=record_digest)
        if record_digest(canonical) == previous_digest:
            return "conflict_kept"

        self.seen[record.lsn] = canonical
        self._drop_key_version(previous, previous_digest)
        self._set_key(canonical, record_digest(canonical))
        return "conflict_replaced"

    def apply_many(self, records: list[WalRecord] | tuple[WalRecord, ...]) -> None:
        for record in records:
            self.apply(record)

    def state_digest(self) -> str:
        hasher = hashlib.sha256()
        hasher.update(b"WAL-REPLAY-STATE-v1\0")
        for key in sorted(self.state):
            entry = self.state[key]
            hasher.update(len(key).to_bytes(8, "little"))
            hasher.update(key)
            hasher.update(entry.lsn.to_bytes(8, "little"))
            hasher.update(entry.digest.encode("ascii"))
            hasher.update(len(entry.value).to_bytes(8, "little"))
            hasher.update(entry.value)
        return hasher.hexdigest()

    def state_view(self) -> dict[bytes, bytes]:
        return {key: entry.value for key, entry in self.state.items()}

    def to_snapshot(self) -> dict[str, object]:
        state = {}
        for key, entry in self.state.items():
            state[base64.b64encode(key).decode("ascii")] = {
                "lsn": entry.lsn,
                "digest": entry.digest,
                "value": base64.b64encode(entry.value).decode("ascii"),
            }
        seen = {}
        for lsn, record in self.seen.items():
            seen[str(lsn)] = {
                "txid": record.txid,
                "op_index": record.op_index,
                "flags": record.flags,
                "key": base64.b64encode(record.key).decode("ascii"),
                "value": base64.b64encode(record.value).decode("ascii"),
            }
        return {
            "format": 1,
            "state": state,
            "seen": seen,
            "stats": self.stats.to_dict(),
        }

    @classmethod
    def from_snapshot(cls, snapshot: dict[str, object]) -> "ReplayEngine":
        if snapshot.get("format") != 1:
            raise ValueError("unsupported replay snapshot format")
        engine = cls()
        for key_b64, raw in dict(snapshot["state"]).items():
            item = dict(raw)
            key = base64.b64decode(key_b64)
            engine.state[key] = StateEntry(
                int(item["lsn"]),
                str(item["digest"]),
                base64.b64decode(item["value"]),
            )
        for lsn_text, raw in dict(snapshot["seen"]).items():
            item = dict(raw)
            engine.seen[int(lsn_text)] = WalRecord(
                int(lsn_text),
                int(item["txid"]),
                int(item["op_index"]),
                base64.b64decode(item["key"]),
                base64.b64decode(item["value"]),
                int(item["flags"]),
            )
        stats = dict(snapshot["stats"])
        engine.stats = ReplayStats(
            applied=int(stats["applied"]),
            duplicates=int(stats["duplicates"]),
            conflicts=int(stats["conflicts"]),
            ignored_older=int(stats["ignored_older"]),
            frames=int(stats["frames"]),
        )
        return engine

    def save_checkpoint(self, path: str | Path) -> None:
        target = Path(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        temporary = target.with_suffix(target.suffix + ".tmp")
        with temporary.open("w", encoding="utf-8") as handle:
            json.dump(self.to_snapshot(), handle, separators=(",", ":"), sort_keys=True)
        temporary.replace(target)

    @classmethod
    def load_checkpoint(cls, path: str | Path) -> "ReplayEngine":
        with Path(path).open(encoding="utf-8") as handle:
            return cls.from_snapshot(json.load(handle))
