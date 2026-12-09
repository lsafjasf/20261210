"""Self-delimiting, CRC-protected WAL frames.

Frame layout (all integers are little-endian):

``magic(4) | version(1) | type(1) | flags(2) | batch_id(8) |
base_lsn(8) | record_count(4) | payload_len(4) | payload | crc32(4)``

The CRC covers the fixed header and payload.  The header is exactly 32
bytes and the trailing CRC is four bytes.
"""

from __future__ import annotations

import struct
import zlib
from dataclasses import dataclass
from typing import Iterable, Sequence

from .errors import FrameFormatError, PayloadTooLargeError

MAGIC = b"BCWL"
VERSION = 1

FRAME_SEGMENT_HEADER = 1
FRAME_BATCH = 2

FLAG_NONE = 0

_HEADER = struct.Struct("<4sBBHQQII")
_U32 = struct.Struct("<I")
_CRC = struct.Struct("<I")

HEADER_SIZE = _HEADER.size
CRC_SIZE = _CRC.size
MAX_PAYLOAD_LEN = 256 * 1024 * 1024


@dataclass(frozen=True)
class Frame:
    frame_type: int
    batch_id: int
    base_lsn: int
    record_count: int
    payload: bytes
    crc: int
    crc_valid: bool

    @property
    def frame_size(self) -> int:
        return HEADER_SIZE + len(self.payload) + CRC_SIZE


def crc32_update(data: bytes, crc: int = 0) -> int:
    return zlib.crc32(data, crc) & 0xFFFFFFFF


def encode_batch_payload(records: Sequence[bytes | str | bytearray | memoryview]) -> bytes:
    parts: list[bytes] = [_U32.pack(len(records))]
    for record in records:
        if isinstance(record, str):
            raw = record.encode("utf-8")
        elif isinstance(record, (bytes, bytearray, memoryview)):
            raw = bytes(record)
        else:
            raise TypeError("WAL records must be bytes-like or str")
        if len(raw) > MAX_PAYLOAD_LEN:
            raise PayloadTooLargeError(f"record is {len(raw)} bytes")
        parts.append(_U32.pack(len(raw)))
        parts.append(raw)
    return b"".join(parts)


def decode_batch_payload(payload: bytes) -> list[bytes]:
    if len(payload) < _U32.size:
        raise FrameFormatError("batch payload is too short for record count")
    (count,) = _U32.unpack_from(payload, 0)
    if count > 10_000_000:
        raise FrameFormatError(f"implausible record count: {count}")
    offset = _U32.size
    records: list[bytes] = []
    for _ in range(count):
        if offset + _U32.size > len(payload):
            raise FrameFormatError("truncated record length")
        (length,) = _U32.unpack_from(payload, offset)
        offset += _U32.size
        if length > MAX_PAYLOAD_LEN or offset + length > len(payload):
            raise FrameFormatError("truncated or oversized record payload")
        records.append(payload[offset : offset + length])
        offset += length
    if offset != len(payload):
        raise FrameFormatError("trailing bytes after batch records")
    return records


def encode_frame(
    frame_type: int,
    batch_id: int,
    base_lsn: int,
    payload: bytes = b"",
    *,
    record_count: int = 0,
    flags: int = FLAG_NONE,
) -> bytes:
    if not 0 <= frame_type <= 0xFF:
        raise ValueError("frame_type must fit uint8")
    if not 0 <= flags <= 0xFFFF:
        raise ValueError("flags must fit uint16")
    if not 0 <= batch_id <= 0xFFFFFFFFFFFFFFFF:
        raise ValueError("batch_id must fit uint64")
    if not 0 <= base_lsn <= 0xFFFFFFFFFFFFFFFF:
        raise ValueError("base_lsn must fit uint64")
    if len(payload) > MAX_PAYLOAD_LEN:
        raise PayloadTooLargeError("frame payload exceeds maximum")
    header = _HEADER.pack(
        MAGIC,
        VERSION,
        frame_type,
        flags,
        batch_id,
        base_lsn,
        record_count,
        len(payload),
    )
    crc = crc32_update(payload, crc32_update(header))
    return header + payload + _CRC.pack(crc)


def encode_batch_frame(batch_id: int, base_lsn: int, records: Sequence[bytes]) -> bytes:
    payload = encode_batch_payload(records)
    return encode_frame(
        FRAME_BATCH,
        batch_id,
        base_lsn,
        payload,
        record_count=len(records),
    )


def decode_header(header: bytes) -> tuple[bytes, int, int, int, int, int, int, int]:
    if len(header) != HEADER_SIZE:
        raise FrameFormatError(f"expected {HEADER_SIZE} header bytes, got {len(header)}")
    return _HEADER.unpack(header)


def parse_frame_bytes(data: bytes, offset: int = 0) -> Frame:
    """Parse one complete frame from ``data`` at ``offset``."""
    if offset < 0 or offset + HEADER_SIZE > len(data):
        raise FrameFormatError("not enough bytes for frame header")
    magic, version, frame_type, flags, batch_id, base_lsn, count, payload_len = (
        decode_header(data[offset : offset + HEADER_SIZE])
    )
    if magic != MAGIC:
        raise FrameFormatError("bad frame magic")
    if version != VERSION:
        raise FrameFormatError(f"unsupported frame version: {version}")
    end = offset + HEADER_SIZE + payload_len + CRC_SIZE
    if end > len(data):
        raise FrameFormatError("frame is truncated")
    payload_start = offset + HEADER_SIZE
    payload_end = payload_start + payload_len
    payload = data[payload_start:payload_end]
    (stored_crc,) = _CRC.unpack_from(data, payload_end)
    calculated = crc32_update(data[offset:payload_end])
    return Frame(
        frame_type=frame_type,
        batch_id=batch_id,
        base_lsn=base_lsn,
        record_count=count,
        payload=payload,
        crc=stored_crc,
        crc_valid=stored_crc == calculated,
    )


def iter_frames_from_bytes(data: bytes) -> Iterable[tuple[int, Frame]]:
    offset = 0
    while offset < len(data):
        frame = parse_frame_bytes(data, offset)
        yield offset, frame
        offset += frame.frame_size
