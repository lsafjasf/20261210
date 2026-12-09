"""On-wire frame format with magic re-synchronisation.

A batch is a concatenation of frames::

    BATCH_MAGIC (4 bytes, appears exactly once at the batch start)
    frame*

Each frame is::

    FRAME_MAGIC (b"BI\\x1e\\x2f", 4 bytes)
    kind       (1 byte, see KIND_* constants)
    length     (4 bytes, big-endian unsigned: payload byte count)
    crc32      (4 bytes, big-endian unsigned: CRC-32 of the payload)
    payload    (``length`` bytes)

The frame header CRC protects the logical payload (e.g. compressed block
bytes).  Length/truncation errors are detected structurally, so a single
corrupted frame only invalidates itself: the scanner searches for the next
magic marker instead of aborting the whole batch.
"""

from __future__ import annotations

import enum
import struct
import zlib
from dataclasses import dataclass

BATCH_MAGIC = b"BIBA"
FRAME_MAGIC = b"BI\x1e/"
KIND_MANIFEST = 1
KIND_BLOCK = 2

FRAME_HEADER_SIZE = 13  # magic(4) + kind(1) + length(4) + crc(4)
MAX_PAYLOAD = 0xFFFFFFFF


class FrameStatus(enum.Enum):
    """Outcome of attempting to read a single frame."""

    OK = "ok"
    CRC_MISMATCH = "crc_mismatch"
    UNKNOWN_KIND = "unknown_kind"
    TRUNCATED = "truncated"


@dataclass(slots=True)
class Frame:
    """One parsed frame, including frames that failed validation.

    ``payload`` is ``None`` for every non-OK status so callers can never
    accidentally consume unchecked bytes.
    """

    kind: int
    payload: bytes | None
    status: FrameStatus
    offset: int

    @property
    def ok(self) -> bool:
        return self.status is FrameStatus.OK


def encode_frame(kind: int, payload: bytes) -> bytes:
    """Serialise ``payload`` into a self-delimited, checksummed frame."""
    if kind < 0 or kind > 0xFF:
        raise ValueError("frame kind must fit in one byte")
    if len(payload) > MAX_PAYLOAD:
        raise ValueError("frame payload too large")
    header = FRAME_MAGIC + struct.pack(">BII", kind, len(payload), zlib.crc32(payload))
    return header + payload


def _next_magic(buf: bytes, start: int) -> int:
    """Return the index of the next frame magic at or after ``start``."""
    return buf.find(FRAME_MAGIC, start)


def _parse_one(buf: bytes, offset: int) -> tuple[Frame, int]:
    """Parse the frame beginning exactly at ``offset``.

    Returns the frame and the offset where scanning should continue.
    """
    if len(buf) - offset < FRAME_HEADER_SIZE:
        return Frame(0, None, FrameStatus.TRUNCATED, offset), len(buf)

    kind, length, expected_crc = struct.unpack_from(
        ">BII", buf, offset + len(FRAME_MAGIC)
    )
    payload_start = offset + FRAME_HEADER_SIZE
    payload_end = payload_start + length
    if payload_end > len(buf):
        # A truncated tail cannot overwrite another frame; resync in case
        # more frames were appended after the damaged region.
        resume = _next_magic(buf, offset + 1)
        if resume == -1:
            resume = len(buf)
        return Frame(kind, None, FrameStatus.TRUNCATED, offset), resume

    payload = buf[payload_start:payload_end]
    if zlib.crc32(payload) != expected_crc:
        resume = _next_magic(buf, offset + 1)
        if resume == -1:
            resume = payload_end
        return Frame(kind, None, FrameStatus.CRC_MISMATCH, offset), resume

    if kind not in (KIND_MANIFEST, KIND_BLOCK):
        return (
            Frame(kind, None, FrameStatus.UNKNOWN_KIND, offset),
            payload_end,
        )
    return Frame(kind, payload, FrameStatus.OK, offset), payload_end


def parse_batch(buf: bytes) -> list[Frame]:
    """Scan ``buf`` and return every frame, valid or not, in wire order.

    Corruption never raises: damaged regions become non-OK frames and the
    scanner re-synchronises on the next magic marker.
    """
    frames: list[Frame] = []
    offset = 0
    if buf.startswith(BATCH_MAGIC):
        offset = len(BATCH_MAGIC)

    while True:
        marker = _next_magic(buf, offset)
        if marker == -1:
            if offset < len(buf):
                frames.append(Frame(0, None, FrameStatus.TRUNCATED, offset))
            break
        frame, offset = _parse_one(buf, marker)
        frames.append(frame)
    return frames
