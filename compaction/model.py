from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field, replace
from typing import Any, Iterable, Literal

from .errors import CorruptStoreError

Op = Literal["put", "del"]
SegmentKind = Literal["log", "version"]


@dataclass(frozen=True, slots=True)
class Record:
    key: str
    seq: int
    op: Op
    value: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.key, str) or not self.key:
            raise ValueError("record key must be a non-empty string")
        if self.seq < 0:
            raise ValueError("record seq must be non-negative")
        if self.op == "put" and self.value is None:
            raise ValueError("put record requires a value")
        if self.op == "del" and self.value is not None:
            raise ValueError("del record must not carry a value")
        if self.op not in ("put", "del"):
            raise ValueError(f"unknown operation: {self.op!r}")

    def to_json(self) -> str:
        payload: dict[str, Any] = {
            "key": self.key,
            "seq": self.seq,
            "op": self.op,
        }
        if self.op == "put":
            payload["value"] = self.value
        return json.dumps(payload, ensure_ascii=False, separators=(",", ":"))

    @classmethod
    def from_obj(cls, obj: Any) -> "Record":
        if not isinstance(obj, dict):
            raise CorruptStoreError("record must be a JSON object")
        try:
            key = obj["key"]
            seq = obj["seq"]
            op = obj["op"]
        except KeyError as exc:
            raise CorruptStoreError(f"record missing {exc.args[0]!r}") from exc
        if not isinstance(seq, int) or isinstance(seq, bool):
            raise CorruptStoreError("record seq must be an integer")
        if op not in ("put", "del"):
            raise CorruptStoreError(f"unknown record operation: {op!r}")
        value = obj.get("value")
        if op == "put" and not isinstance(value, str):
            raise CorruptStoreError("put record value must be a string")
        if op == "del" and "value" in obj:
            raise CorruptStoreError("del record must not carry a value")
        try:
            return cls(key=key, seq=seq, op=op, value=value)
        except ValueError as exc:
            raise CorruptStoreError(str(exc)) from exc


@dataclass(frozen=True, slots=True)
class SegmentRef:
    id: str
    kind: SegmentKind
    files: tuple[str, ...]
    record_count: int
    min_seq: int
    max_seq: int
    min_key: str | None
    max_key: str | None

    def __post_init__(self) -> None:
        if not self.id or not self.files:
            raise ValueError("segment id and at least one file are required")
        if self.kind not in ("log", "version"):
            raise ValueError(f"unknown segment kind: {self.kind!r}")
        if self.record_count < 0:
            raise ValueError("segment record_count must be non-negative")
        if any(not path or path.startswith("/") for path in self.files):
            raise ValueError("segment files must be non-empty relative paths")

    def to_obj(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "kind": self.kind,
            "files": list(self.files),
            "record_count": self.record_count,
            "min_seq": self.min_seq,
            "max_seq": self.max_seq,
            "min_key": self.min_key,
            "max_key": self.max_key,
        }

    @classmethod
    def from_obj(cls, obj: Any) -> "SegmentRef":
        if not isinstance(obj, dict):
            raise CorruptStoreError("segment reference must be an object")
        try:
            ref = cls(
                id=str(obj["id"]),
                kind=obj["kind"],
                files=tuple(str(path) for path in obj["files"]),
                record_count=int(obj["record_count"]),
                min_seq=int(obj["min_seq"]),
                max_seq=int(obj["max_seq"]),
                min_key=obj.get("min_key"),
                max_key=obj.get("max_key"),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise CorruptStoreError(f"invalid segment reference: {exc}") from exc
        return ref


@dataclass(frozen=True, slots=True)
class Manifest:
    format: int
    generation: int
    next_seq: int
    segments: tuple[SegmentRef, ...]
    committed_jobs: tuple[str, ...] = ()
    commit_id: str | None = None
    created_at: str | None = None

    def to_obj(self) -> dict[str, Any]:
        return {
            "format": self.format,
            "generation": self.generation,
            "next_seq": self.next_seq,
            "segments": [segment.to_obj() for segment in self.segments],
            "committed_jobs": list(self.committed_jobs),
            "commit_id": self.commit_id,
            "created_at": self.created_at,
        }

    @classmethod
    def from_obj(cls, obj: Any) -> "Manifest":
        if not isinstance(obj, dict):
            raise CorruptStoreError("manifest must be a JSON object")
        if obj.get("format") != 1:
            raise CorruptStoreError(f"unsupported manifest format: {obj.get('format')!r}")
        try:
            return cls(
                format=1,
                generation=int(obj["generation"]),
                next_seq=int(obj["next_seq"]),
                segments=tuple(SegmentRef.from_obj(item) for item in obj["segments"]),
                committed_jobs=tuple(str(item) for item in obj.get("committed_jobs", ())),
                commit_id=obj.get("commit_id"),
                created_at=obj.get("created_at"),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise CorruptStoreError(f"invalid manifest: {exc}") from exc

    @property
    def segment_ids(self) -> tuple[str, ...]:
        return tuple(segment.id for segment in self.segments)

    def with_segments(self, segments: Iterable[SegmentRef], **changes: Any) -> "Manifest":
        return replace(self, segments=tuple(segments), **changes)

    @staticmethod
    def empty() -> "Manifest":
        return Manifest(format=1, generation=0, next_seq=0, segments=())

    def fingerprint(self) -> str:
        encoded = json.dumps(
            {
                "format": self.format,
                "generation": self.generation,
                "segments": [segment.to_obj() for segment in self.segments],
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()


@dataclass(slots=True)
class PartMeta:
    name: str
    records: int
    bytes: int
    sha256: str
    min_key: str | None
    max_key: str | None

    def to_obj(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "records": self.records,
            "bytes": self.bytes,
            "sha256": self.sha256,
            "min_key": self.min_key,
            "max_key": self.max_key,
        }

    @classmethod
    def from_obj(cls, obj: Any) -> "PartMeta":
        try:
            return cls(
                name=str(obj["name"]),
                records=int(obj["records"]),
                bytes=int(obj["bytes"]),
                sha256=str(obj["sha256"]),
                min_key=obj.get("min_key"),
                max_key=obj.get("max_key"),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise CorruptStoreError(f"invalid part metadata: {exc}") from exc


@dataclass(slots=True)
class CursorState:
    segment_id: str
    offset: int
    last_key: str | None = None
    last_seq: int = -1

    def to_obj(self) -> dict[str, Any]:
        return {
            "segment_id": self.segment_id,
            "offset": self.offset,
            "last_key": self.last_key,
            "last_seq": self.last_seq,
        }

    @classmethod
    def from_obj(cls, obj: Any) -> "CursorState":
        try:
            return cls(
                segment_id=str(obj["segment_id"]),
                offset=int(obj["offset"]),
                last_key=obj.get("last_key"),
                last_seq=int(obj.get("last_seq", -1)),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise CorruptStoreError(f"invalid cursor checkpoint: {exc}") from exc


@dataclass(slots=True)
class JobState:
    format: int
    op_id: str
    snapshot_generation: int
    snapshot_fingerprint: str
    sources: list[SegmentRef]
    phase: str
    cursors: list[CursorState]
    parts: list[PartMeta]
    stats: dict[str, int] = field(default_factory=dict)
    effective_workers: int = 1
    target_generation: int | None = None
    created_at: str | None = None
    updated_at: str | None = None

    def to_obj(self) -> dict[str, Any]:
        return {
            "format": self.format,
            "op_id": self.op_id,
            "snapshot_generation": self.snapshot_generation,
            "snapshot_fingerprint": self.snapshot_fingerprint,
            "sources": [source.to_obj() for source in self.sources],
            "phase": self.phase,
            "cursors": [cursor.to_obj() for cursor in self.cursors],
            "parts": [part.to_obj() for part in self.parts],
            "stats": dict(self.stats),
            "effective_workers": self.effective_workers,
            "target_generation": self.target_generation,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }

    @classmethod
    def from_obj(cls, obj: Any) -> "JobState":
        if not isinstance(obj, dict) or obj.get("format") != 1:
            raise CorruptStoreError("unsupported compaction job state")
        try:
            return cls(
                format=1,
                op_id=str(obj["op_id"]),
                snapshot_generation=int(obj["snapshot_generation"]),
                snapshot_fingerprint=str(obj["snapshot_fingerprint"]),
                sources=[SegmentRef.from_obj(item) for item in obj["sources"]],
                phase=str(obj["phase"]),
                cursors=[CursorState.from_obj(item) for item in obj["cursors"]],
                parts=[PartMeta.from_obj(item) for item in obj["parts"]],
                stats={str(k): int(v) for k, v in obj.get("stats", {}).items()},
                effective_workers=int(obj.get("effective_workers", 1)),
                target_generation=(
                    None
                    if obj.get("target_generation") is None
                    else int(obj["target_generation"])
                ),
                created_at=obj.get("created_at"),
                updated_at=obj.get("updated_at"),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise CorruptStoreError(f"invalid compaction job state: {exc}") from exc
