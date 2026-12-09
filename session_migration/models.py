from __future__ import annotations

import hashlib
import json
import time
from dataclasses import asdict, dataclass, field
from enum import Enum
from typing import Any

LIMIT_SWITCH_S = 10.0
LIMIT_ROLLBACK_READ_S = 5.0
RETENTION_DELAY_S = 1800.0
MEMORY_LIMIT_BYTES = 128 * 1024 * 1024
LIMIT_MEMORY_BYTES = MEMORY_LIMIT_BYTES


class MigrationPhase(str, Enum):
    INITIAL = "initial"
    SNAPSHOT = "snapshot"
    CATCHING_UP = "catching_up"
    ACTIVE_TARGET = "active_target"
    ROLLING_BACK = "rolling_back"
    ACTIVE_SOURCE = "active_source"


def time_ns() -> int:
    return time.time_ns()


def monotonic_s() -> float:
    return time.perf_counter()


def canonical_json(value: Any) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


def checksum(value: Any) -> str:
    return hashlib.sha256(canonical_json(value)).hexdigest()


def deterministic_id(prefix: str, *parts: Any) -> str:
    material = "|".join(str(part) for part in parts).encode("utf-8")
    return f"{prefix}-{hashlib.sha256(material).hexdigest()[:20]}"


@dataclass
class SessionRecord:
    session_id: str
    identity_id: str
    request_id: str | None = None
    login_key: str | None = None
    generation: int = 1
    roles: tuple[str, ...] = ("user",)
    heartbeat_count: int = 0
    last_seen_ns: int = 0
    created_at_ns: int = 0
    updated_at_ns: int = 0
    payload: str = ""
    version: int = 1

    def fingerprint(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "identity_id": self.identity_id,
            "request_id": self.request_id,
            "login_key": self.login_key,
            "generation": self.generation,
            "roles": list(self.roles),
            "heartbeat_count": self.heartbeat_count,
            "last_seen_ns": self.last_seen_ns,
            "created_at_ns": self.created_at_ns,
            "updated_at_ns": self.updated_at_ns,
            "payload": self.payload,
            "version": self.version,
        }

    def to_dict(self) -> dict[str, Any]:
        return self.fingerprint()

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> "SessionRecord":
        return cls(
            session_id=value["session_id"],
            identity_id=value["identity_id"],
            request_id=value.get("request_id"),
            login_key=value.get("login_key"),
            generation=int(value.get("generation", 1)),
            roles=tuple(value.get("roles", ("user",))),
            heartbeat_count=int(value.get("heartbeat_count", 0)),
            last_seen_ns=int(value.get("last_seen_ns", 0)),
            created_at_ns=int(value.get("created_at_ns", 0)),
            updated_at_ns=int(value.get("updated_at_ns", 0)),
            payload=str(value.get("payload", "")),
            version=int(value.get("version", 1)),
        )

    def encoded_size(self) -> int:
        return len(canonical_json(self.to_dict()))


@dataclass(frozen=True)
class LoginRequest:
    request_id: str
    login_key: str
    identity_id: str
    generation: int = 1
    roles: tuple[str, ...] = ("user",)
    payload: str = ""
    session_id: str | None = None


@dataclass
class Operation:
    op_id: str
    seq: int
    kind: str
    source_instance_id: str
    session_id: str
    occurred_ns: int
    record: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> "Operation":
        return cls(
            op_id=value["op_id"],
            seq=int(value["seq"]),
            kind=value["kind"],
            source_instance_id=value["source_instance_id"],
            session_id=value["session_id"],
            occurred_ns=int(value["occurred_ns"]),
            record=value["record"],
        )


@dataclass
class LoginOutcome:
    session: SessionRecord
    created: bool = False
    replayed: bool = False
    key_reused: bool = False
    operation: Operation | None = None


@dataclass
class Snapshot:
    migration_id: str
    source_instance_id: str
    cursor_seq: int
    created_ns: int
    sessions: list[dict[str, Any]] = field(default_factory=list)
    format_version: int = 1

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> "Snapshot":
        return cls(
            migration_id=value["migration_id"],
            source_instance_id=value["source_instance_id"],
            cursor_seq=int(value["cursor_seq"]),
            created_ns=int(value["created_ns"]),
            sessions=list(value.get("sessions", [])),
            format_version=int(value.get("format_version", 1)),
        )


@dataclass
class RetentionItem:
    session_id: str
    instance_id: str
    scheduled_at_ns: int
    due_at_ns: int
    size_bytes: int


@dataclass
class ReapedBatch:
    removed: list[str] = field(default_factory=list)
    removed_bytes: int = 0


@dataclass
class MigrationMemory:
    limit_bytes: int = MEMORY_LIMIT_BYTES
    charged_bytes: int = 0
    peak_charged_bytes: int = 0
