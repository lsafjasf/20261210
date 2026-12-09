"""Handoff manifest data model and safe path handling.

The manifest is the ownership contract for a cleanup run: every file that
exists in either generation is enumerated with content metadata, and the
rollback tree location of each old-generation file is recorded before any
deletion becomes possible.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
from dataclasses import dataclass, field, asdict
from typing import Iterable

GENERATION_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,31}$")


class ManifestError(ValueError):
    """Raised when a manifest or a path inside one is invalid."""


def validate_generation_id(generation_id: str) -> str:
    """Reject generation ids that could escape ``generations/`` or collide.

    Allowed ids are short, single-segment names made of word/dot/dash
    characters (``old``, ``new``, ``g-2026`` ...).  Absolute paths, path
    separators and ``..`` traversal are all rejected.
    """

    if (
        not isinstance(generation_id, str)
        or not GENERATION_RE.match(generation_id)
        or generation_id in (".", "..")
        or generation_id.startswith(".")
    ):
        raise ManifestError(f"invalid generation id: {generation_id!r}")
    return generation_id


def safe_relative_path(relative: str) -> str:
    """Normalize a generation-relative path and reject traversal attempts.

    The returned value always uses ``/`` separators, never starts with one and
    contains no ``..`` segment, so it can be joined onto a generation root
    without escaping it.
    """

    if not isinstance(relative, str) or not relative:
        raise ManifestError("relative path must be a non-empty string")
    normalized = relative.replace(os.sep, "/")
    if normalized.startswith("/"):
        raise ManifestError(f"absolute paths are not allowed: {relative!r}")
    parts: list[str] = []
    for part in normalized.split("/"):
        if part in ("", "."):
            if part == "":
                raise ManifestError(
                    f"empty path segment not allowed: {relative!r}"
                )
            continue
        if part == "..":
            raise ManifestError(f"path traversal not allowed: {relative!r}")
        parts.append(part)
    if not parts:
        raise ManifestError(f"path has no usable segments: {relative!r}")
    return "/".join(parts)


@dataclass(frozen=True)
class FileMeta:
    """Content metadata for one physical file."""

    path: str
    sha256: str
    size: int
    mode: int
    mtime_ns: int
    inode: int

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict) -> "FileMeta":
        return cls(
            path=safe_relative_path(data["path"]),
            sha256=str(data["sha256"]),
            size=int(data["size"]),
            mode=int(data["mode"]),
            mtime_ns=int(data["mtime_ns"]),
            inode=int(data["inode"]),
        )


@dataclass
class ManifestEntry:
    """One relative path as seen by both generations."""

    path: str
    old: FileMeta | None = None
    new: FileMeta | None = None
    backup_relative: str | None = None
    backup_inode: int | None = None

    def to_dict(self) -> dict:
        return {
            "path": self.path,
            "old": self.old.to_dict() if self.old else None,
            "new": self.new.to_dict() if self.new else None,
            "backup_relative": self.backup_relative,
            "backup_inode": self.backup_inode,
        }

    @classmethod
    def from_dict(cls, data: dict) -> "ManifestEntry":
        return cls(
            path=safe_relative_path(data["path"]),
            old=FileMeta.from_dict(data["old"]) if data.get("old") else None,
            new=FileMeta.from_dict(data["new"]) if data.get("new") else None,
            backup_relative=(
                safe_relative_path(data["backup_relative"])
                if data.get("backup_relative")
                else None
            ),
            backup_inode=(
                int(data["backup_inode"])
                if data.get("backup_inode") is not None
                else None
            ),
        )


@dataclass
class HandoffManifest:
    """Full ownership contract persisted as ``handoff.json`` per run."""

    run_id: str
    old_generation: str
    new_generation: str
    entries: list[ManifestEntry] = field(default_factory=list)
    old_bytes: int = 0
    new_bytes: int = 0
    digest: str = ""
    created_at_ns: int = 0

    def entry_for(self, relative_path: str) -> ManifestEntry | None:
        target = safe_relative_path(relative_path)
        for entry in self.entries:
            if entry.path == target:
                return entry
        return None

    def old_entries(self) -> Iterable[ManifestEntry]:
        return (entry for entry in self.entries if entry.old is not None)

    def to_dict(self) -> dict:
        payload = {
            "run_id": self.run_id,
            "old_generation": self.old_generation,
            "new_generation": self.new_generation,
            "entries": [entry.to_dict() for entry in self.entries],
            "old_bytes": self.old_bytes,
            "new_bytes": self.new_bytes,
            "created_at_ns": self.created_at_ns,
        }
        payload["digest"] = compute_digest(payload)
        return payload

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), indent=2, sort_keys=True)

    @classmethod
    def from_dict(cls, data: dict) -> "HandoffManifest":
        manifest = cls(
            run_id=str(data["run_id"]),
            old_generation=validate_generation_id(data["old_generation"]),
            new_generation=validate_generation_id(data["new_generation"]),
            entries=[
                ManifestEntry.from_dict(item) for item in data.get("entries", [])
            ],
            old_bytes=int(data.get("old_bytes", 0)),
            new_bytes=int(data.get("new_bytes", 0)),
            digest=str(data.get("digest", "")),
            created_at_ns=int(data.get("created_at_ns", 0)),
        )
        expected = compute_digest(
            {
                "run_id": manifest.run_id,
                "old_generation": manifest.old_generation,
                "new_generation": manifest.new_generation,
                "entries": [entry.to_dict() for entry in manifest.entries],
                "old_bytes": manifest.old_bytes,
                "new_bytes": manifest.new_bytes,
                "created_at_ns": manifest.created_at_ns,
            }
        )
        if manifest.digest and manifest.digest != expected:
            raise ManifestError("handoff manifest digest mismatch")
        manifest.digest = expected
        return manifest


def compute_digest(payload: dict) -> str:
    """Stable SHA-256 over the canonical JSON encoding of a payload."""

    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def hash_file(path: str) -> tuple[str, int]:
    """Return ``(sha256, size)`` streaming through a file in chunks."""

    digest = hashlib.sha256()
    total = 0
    with open(path, "rb") as handle:
        while True:
            chunk = handle.read(1024 * 1024)
            if not chunk:
                break
            digest.update(chunk)
            total += len(chunk)
    return digest.hexdigest(), total
