"""Physical segment files and rotation marker helpers."""

from __future__ import annotations

import json
import os
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from .frame import encode_segment_header

SEGMENT_PREFIX = "seg-"
SEGMENT_SUFFIX = ".wal"
SEAL_SUFFIX = ".seal"
LOCK_NAME = "wal.lock"


def segment_filename(segment_id: int) -> str:
    return f"{SEGMENT_PREFIX}{segment_id:012d}{SEGMENT_SUFFIX}"


def segment_path(root: str | os.PathLike[str], segment_id: int) -> str:
    return os.path.join(os.fspath(root), segment_filename(segment_id))


def seal_path(path: str) -> str:
    return path + SEAL_SUFFIX


def fsync_directory(root: str | os.PathLike[str]) -> None:
    flags = os.O_RDONLY
    if hasattr(os, "O_DIRECTORY"):
        flags |= os.O_DIRECTORY
    fd = os.open(os.fspath(root), flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def acquire_process_lock(root: str | os.PathLike[str]):
    import fcntl

    lock_fd = os.open(
        os.path.join(os.fspath(root), LOCK_NAME),
        os.O_RDWR | os.O_CREAT,
        0o644,
    )
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        os.close(lock_fd)
        raise
    return lock_fd


def release_process_lock(lock_fd: int) -> None:
    import fcntl

    try:
        fcntl.flock(lock_fd, fcntl.LOCK_UN)
    finally:
        os.close(lock_fd)


@dataclass
class SegmentWriter:
    path: str
    segment_id: int
    fd: int
    size: int
    record_count: int = 0
    sealed: bool = False
    closed: bool = False

    @classmethod
    def create(
        cls,
        root: str | os.PathLike[str],
        segment_id: int,
        *,
        durable: bool = True,
        created_ns: Optional[int] = None,
    ) -> "SegmentWriter":
        path = segment_path(root, segment_id)
        fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_APPEND, 0o644)
        header = encode_segment_header(
            segment_id, created_ns if created_ns is not None else time.time_ns()
        )
        try:
            _write_all(fd, header)
            if durable:
                os.fsync(fd)
        except BaseException:
            os.close(fd)
            raise
        return cls(path=path, segment_id=segment_id, fd=fd, size=len(header))

    @classmethod
    def open_append(cls, path: str, segment_id: int) -> "SegmentWriter":
        fd = os.open(path, os.O_RDWR | os.O_APPEND, 0o644)
        return cls(
            path=path,
            segment_id=segment_id,
            fd=fd,
            size=os.fstat(fd).st_size,
        )

    def append(self, frame: bytes) -> int:
        written = _write_all(self.fd, frame)
        self.size += written
        self.record_count += 1
        return written

    def fsync(self) -> None:
        os.fsync(self.fd)

    def mark_sealed(self) -> None:
        self.sealed = True

    def close(self, *, durable: bool = True) -> None:
        if self.closed:
            return
        try:
            if durable:
                os.fsync(self.fd)
        finally:
            os.close(self.fd)
            self.closed = True


def _write_all(fd: int, data: bytes) -> int:
    view = memoryview(data)
    total = 0
    while total < len(data):
        written = os.write(fd, view[total:])
        if written <= 0:
            raise OSError("short write to WAL segment")
        total += written
    return total


def write_seal_marker(
    segment: SegmentWriter,
    *,
    last_lsn: int,
    rotation_count: int,
    durable: bool = True,
) -> str:
    """Atomically publish a sealed boundary for tail followers."""
    marker = seal_path(segment.path)
    temporary = marker + f".tmp-{os.getpid()}"
    payload = json.dumps(
        {
            "segment_id": segment.segment_id,
            "path": os.path.basename(segment.path),
            "record_count": segment.record_count,
            "end_offset": segment.size,
            "last_lsn": last_lsn,
            "rotation_count": rotation_count,
            "sealed_at_ns": time.time_ns(),
        },
        separators=(",", ":"),
    ).encode("utf-8")
    fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
    try:
        _write_all(fd, payload)
        if durable:
            os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(temporary, marker)
    if durable:
        fsync_directory(os.path.dirname(segment.path))
    return marker


def read_seal_marker(path: str) -> Optional[dict]:
    marker = seal_path(path)
    try:
        with open(marker, "rb") as fp:
            return json.loads(fp.read().decode("utf-8"))
    except (FileNotFoundError, json.JSONDecodeError, OSError):
        return None


def discover_segment_ids(root: str | os.PathLike[str]) -> list[int]:
    root_path = Path(root)
    ids: list[int] = []
    for name in os.listdir(root_path):
        if name.startswith(SEGMENT_PREFIX) and name.endswith(SEGMENT_SUFFIX):
            suffix = name[len(SEGMENT_PREFIX) : -len(SEGMENT_SUFFIX)]
            if suffix.isdigit():
                ids.append(int(suffix))
    return sorted(ids)
