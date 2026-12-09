"""Durable, checksummed checkpoint storage for one contiguous group stream.

The checkpoint intentionally stores only the committed position and the
single group that is currently being processed.  Completed groups are never
retained: the committed cursor is the authority that prevents reprocessing.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Optional

FORMAT = "multi-stage-checkpoint/1"
CHECKPOINT_NAME = "checkpoint.json"


class CheckpointError(RuntimeError):
    """Base class for checkpoint protocol failures."""


class CheckpointCorrupt(CheckpointError):
    """The checkpoint file fails parsing or checksum verification."""


def fsync_directory(path: str | os.PathLike[str]) -> None:
    """Fsync a directory so a rename is durable after power loss."""
    flags = os.O_RDONLY
    if hasattr(os, "O_DIRECTORY"):
        flags |= os.O_DIRECTORY
    descriptor = os.open(path, flags)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def atomic_write_bytes(path: str | os.PathLike[str], data: bytes) -> None:
    """Write bytes to a temp file, fsync it, and atomically replace ``path``."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{target.name}.", suffix=".tmp", dir=target.parent
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, target)
        fsync_directory(target.parent)
    except BaseException:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass
        raise


def canonical_json(value: dict[str, Any]) -> bytes:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")


def checksum_payload(value: dict[str, Any]) -> str:
    return hashlib.sha256(canonical_json(value)).hexdigest()


@dataclass(frozen=True)
class PendingGroup:
    group_id: int
    position: int
    stage_cursor: int
    stage_count: int
    stage_digests: tuple[str, ...] = field(default_factory=tuple)
    started_at: float = 0.0
    updated_at: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "group_id": self.group_id,
            "position": self.position,
            "stage_cursor": self.stage_cursor,
            "stage_count": self.stage_count,
            "stage_digests": list(self.stage_digests),
            "started_at": self.started_at,
            "updated_at": self.updated_at,
        }

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> "PendingGroup":
        try:
            return cls(
                group_id=int(value["group_id"]),
                position=int(value["position"]),
                stage_cursor=int(value["stage_cursor"]),
                stage_count=int(value["stage_count"]),
                stage_digests=tuple(str(item) for item in value.get("stage_digests", ())),
                started_at=float(value.get("started_at", 0.0)),
                updated_at=float(value.get("updated_at", 0.0)),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise CheckpointCorrupt(f"invalid pending group: {exc}") from exc


@dataclass
class CheckpointState:
    committed_group_id: int = 0
    committed_position: int = 0
    pending: Optional[PendingGroup] = None
    format: str = FORMAT
    generation: int = 1
    updated_at: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "format": self.format,
            "generation": self.generation,
            "committed_group_id": self.committed_group_id,
            "committed_position": self.committed_position,
            "pending": self.pending.to_dict() if self.pending else None,
            "updated_at": self.updated_at,
        }

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> "CheckpointState":
        if value.get("format") != FORMAT:
            raise CheckpointCorrupt(f"unsupported checkpoint format: {value.get('format')!r}")
        pending_value = value.get("pending")
        return cls(
            format=str(value["format"]),
            generation=int(value.get("generation", 1)),
            committed_group_id=int(value.get("committed_group_id", 0)),
            committed_position=int(value.get("committed_position", 0)),
            pending=PendingGroup.from_dict(pending_value) if pending_value else None,
            updated_at=float(value.get("updated_at", 0.0)),
        )


SaveHook = Callable[[str, CheckpointState], None]


class CheckpointStore:
    """Load, validate and atomically update the checkpoint file."""

    def __init__(
        self,
        root: str | os.PathLike[str],
        *,
        file_name: str = CHECKPOINT_NAME,
        save_hook: Optional[SaveHook] = None,
        clean_temp_files: bool = True,
    ) -> None:
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.path = self.root / file_name
        self.save_hook = save_hook
        if clean_temp_files:
            self._clean_temp_files()
        self._state = self._load()

    @property
    def state(self) -> CheckpointState:
        return self._state

    def _clean_temp_files(self) -> None:
        for temporary in self.root.glob(f".{self.path.name}.*.tmp"):
            try:
                temporary.unlink()
            except FileNotFoundError:
                pass

    def _load(self) -> CheckpointState:
        if not self.path.exists():
            return CheckpointState(updated_at=time.time())
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise CheckpointCorrupt(f"cannot read checkpoint {self.path}: {exc}") from exc
        if not isinstance(raw, dict):
            raise CheckpointCorrupt("checkpoint root must be a JSON object")
        stored_checksum = raw.get("checksum", "")
        unsigned = {key: value for key, value in raw.items() if key != "checksum"}
        expected = checksum_payload(unsigned)
        if not hmac.compare_digest(str(stored_checksum), expected):
            raise CheckpointCorrupt("checkpoint checksum mismatch")
        return CheckpointState.from_dict(unsigned)

    def encode(self, state: CheckpointState) -> bytes:
        unsigned = state.to_dict()
        document = dict(unsigned)
        document["checksum"] = checksum_payload(unsigned)
        return (json.dumps(document, indent=2, sort_keys=True, ensure_ascii=False) + "\n").encode("utf-8")

    def save(self, state: Optional[CheckpointState] = None) -> CheckpointState:
        state = state or self._state
        state.updated_at = time.time()
        if self.save_hook is not None:
            self.save_hook("before_atomic_write", state)
        atomic_write_bytes(self.path, self.encode(state))
        self._state = state
        if self.save_hook is not None:
            self.save_hook("after_atomic_replace", state)
        return state

    def begin_group(self, group_id: int, position: int, stage_count: int) -> PendingGroup:
        if stage_count <= 0:
            raise CheckpointError("a group must contain at least one stage")
        current = self._state.pending
        if current is not None and current.group_id != group_id:
            raise CheckpointError(
                f"cannot begin group {group_id}: pending group {current.group_id} exists"
            )
        now = time.time()
        pending = PendingGroup(
            group_id=group_id,
            position=position,
            stage_cursor=0,
            stage_count=stage_count,
            stage_digests=(),
            started_at=current.started_at if current and current.group_id == group_id else now,
            updated_at=now,
        )
        self._state.pending = pending
        self._state.generation += 1
        self.save()
        return pending

    def mark_stage_completed(self, digest: str) -> PendingGroup:
        pending = self._state.pending
        if pending is None:
            raise CheckpointError("cannot mark stage completed without a pending group")
        if pending.stage_cursor >= pending.stage_count:
            raise CheckpointError("all stages are already marked completed")
        digests = list(pending.stage_digests)
        while len(digests) < pending.stage_cursor:
            digests.append("")
        digests.append(digest)
        updated = PendingGroup(
            group_id=pending.group_id,
            position=pending.position,
            stage_cursor=pending.stage_cursor + 1,
            stage_count=pending.stage_count,
            stage_digests=tuple(digests),
            started_at=pending.started_at,
            updated_at=time.time(),
        )
        self._state.pending = updated
        self._state.generation += 1
        self.save()
        return updated

    def commit_group(self, group_id: int, position: int) -> CheckpointState:
        pending = self._state.pending
        if pending is None:
            if (
                self._state.committed_group_id == group_id
                and self._state.committed_position == position
            ):
                return self._state
            raise CheckpointError(
                f"group {group_id} is not pending and is not the committed group"
            )
        if pending.group_id != group_id or pending.position != position:
            raise CheckpointError("commit identity does not match pending checkpoint")
        if pending.stage_cursor != pending.stage_count:
            raise CheckpointError(
                f"refusing commit: group {group_id} has "
                f"{pending.stage_cursor}/{pending.stage_count} completed stages"
            )
        self._state.committed_group_id = group_id
        self._state.committed_position = position
        self._state.pending = None
        self._state.generation += 1
        self.save()
        return self._state

    def checkpoint_bytes(self) -> int:
        return sum(path.stat().st_size for path in self.root.iterdir() if path.is_file())
