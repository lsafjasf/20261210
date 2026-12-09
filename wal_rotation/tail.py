"""Continuous tail reader that crosses online segment generations."""

from __future__ import annotations

import os
import time
from typing import Optional

from .errors import WalCorruptionError
from .frame import (
    DEFAULT_MAX_PAYLOAD,
    FRAME_HEADER_BYTES,
    FRAME_CRC_BYTES,
    RECORD_MAGIC,
    SEGMENT_HEADER_TOTAL,
    decode_record_frame,
    decode_segment_header,
)
from .segment import read_seal_marker, segment_path


class TailFollower:
    """Read complete frames from the current tail and follow rotations.

    A sealed boundary is published with an atomic ``*.wal.seal`` marker after
    the old segment is closed. The follower waits for that marker before moving
    to the next generation, so a new file created during rotation preparation
    cannot cause it to skip records still appended to the old segment.
    """

    def __init__(
        self,
        root: str | os.PathLike[str],
        *,
        poll_interval: float = 0.002,
        max_payload: int = DEFAULT_MAX_PAYLOAD,
    ) -> None:
        self.root = os.path.abspath(os.fspath(root))
        self.poll_interval = max(0.0005, float(poll_interval))
        self.max_payload = int(max_payload)
        self._segment_id = 1
        self._fd: Optional[int] = None
        self._offset = SEGMENT_HEADER_TOTAL
        self._closed = False
        self._open_segment(1)

    @property
    def segment_id(self) -> int:
        return self._segment_id

    @property
    def offset(self) -> int:
        return self._offset

    def close(self) -> None:
        self._closed = True
        if self._fd is not None:
            os.close(self._fd)
            self._fd = None

    def __enter__(self) -> "TailFollower":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()

    def _current_path(self) -> str:
        return segment_path(self.root, self._segment_id)

    def _open_segment(self, segment_id: int) -> None:
        if self._fd is not None:
            os.close(self._fd)
        path = segment_path(self.root, segment_id)
        fd = os.open(path, os.O_RDONLY)
        try:
            header = _pread_exact(fd, SEGMENT_HEADER_TOTAL, 0)
            decode_segment_header(header)
        except BaseException:
            os.close(fd)
            raise
        self._fd = fd
        self._segment_id = segment_id
        self._offset = SEGMENT_HEADER_TOTAL

    def next_record(self, timeout: Optional[float] = None):
        deadline = None if timeout is None else time.monotonic() + timeout
        while not self._closed:
            record = self._read_frame()
            if record is not None:
                return record

            if self._can_cross_boundary():
                self._advance_segment()
                continue

            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return None
                time.sleep(min(self.poll_interval, remaining))
            else:
                time.sleep(self.poll_interval)
        return None

    def _read_frame(self):
        assert self._fd is not None
        fd = self._fd
        size = os.fstat(fd).st_size
        if size < self._offset + FRAME_HEADER_BYTES:
            return None
        header = os.pread(fd, FRAME_HEADER_BYTES, self._offset)
        if len(header) < FRAME_HEADER_BYTES:
            return None
        magic, lsn, segment_id, payload_len = _unpack_frame_header(header)
        if magic != RECORD_MAGIC:
            raise WalCorruptionError(f"bad record magic at offset {self._offset}")
        if payload_len > self.max_payload:
            raise WalCorruptionError("record payload length exceeds limit")
        frame_size = FRAME_HEADER_BYTES + payload_len + FRAME_CRC_BYTES
        if size < self._offset + frame_size:
            return None
        frame = os.pread(fd, frame_size, self._offset)
        if len(frame) < frame_size:
            return None
        record = decode_record_frame(frame, self._offset)
        if record.lsn != lsn or record.segment_id != segment_id:
            raise WalCorruptionError("record header/frame identity mismatch")
        self._offset += frame_size
        return record

    def _can_cross_boundary(self) -> bool:
        path = self._current_path()
        if read_seal_marker(path) is None:
            return False
        next_path = segment_path(self.root, self._segment_id + 1)
        return os.path.exists(next_path)

    def _advance_segment(self) -> None:
        self._open_segment(self._segment_id + 1)


def _unpack_frame_header(header: bytes):
    import struct

    return struct.unpack("<4sQQI", header)


def _pread_exact(fd: int, size: int, offset: int) -> bytes:
    chunks: list[bytes] = []
    remaining = size
    current = offset
    while remaining:
        chunk = os.pread(fd, remaining, current)
        if not chunk:
            break
        chunks.append(chunk)
        current += len(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)
