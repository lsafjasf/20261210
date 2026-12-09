"""Self-delimiting WAL segment and record framing.

A segment starts with a checksummed header. Every record is a checksummed
frame carrying a process-wide monotonic LSN and the segment id where it was
appended. Scanning never yields a frame whose length or CRC is invalid.
"""

from __future__ import annotations

import struct
import zlib
from dataclasses import dataclass
from typing import Iterator

SEGMENT_MAGIC = b"WALR"
SEGMENT_FORMAT_VERSION = 1
RECORD_MAGIC = b"WLR1"

SEGMENT_HEADER_STRUCT = struct.Struct("<4sHQQQ")
SEGMENT_HEADER_CRC_STRUCT = struct.Struct("<I")
FRAME_HEADER_STRUCT = struct.Struct("<4sQQI")
FRAME_CRC_STRUCT = struct.Struct("<I")

SEGMENT_HEADER_BYTES = SEGMENT_HEADER_STRUCT.size
SEGMENT_HEADER_TOTAL = SEGMENT_HEADER_BYTES + SEGMENT_HEADER_CRC_STRUCT.size
FRAME_HEADER_BYTES = FRAME_HEADER_STRUCT.size
FRAME_CRC_BYTES = FRAME_CRC_STRUCT.size

DEFAULT_MAX_PAYLOAD = 32 * 1024 * 1024

STOP_CLEAN_EOF = "clean_eof"
STOP_TRUNCATED_SEGMENT_HEADER = "truncated_segment_header"
STOP_BAD_SEGMENT_HEADER = "bad_segment_header"
STOP_TRUNCATED_FRAME_HEADER = "truncated_frame_header"
STOP_TRUNCATED_FRAME = "truncated_frame"
STOP_BAD_MAGIC = "bad_magic"
STOP_BAD_LENGTH = "bad_length"
STOP_CRC_MISMATCH = "crc_mismatch"

TORN_STOP_REASONS = {
    STOP_TRUNCATED_SEGMENT_HEADER,
    STOP_TRUNCATED_FRAME_HEADER,
    STOP_TRUNCATED_FRAME,
}


@dataclass(frozen=True)
class Record:
    lsn: int
    segment_id: int
    offset: int
    payload: bytes
    frame_size: int


@dataclass(frozen=True)
class SegmentHeader:
    segment_id: int
    created_ns: int
    flags: int


@dataclass
class SegmentScan:
    path: str
    segment_id: int
    records: list[Record]
    valid_end: int
    file_size: int
    stop_reason: str
    header_valid: bool

    @property
    def repaired_bytes(self) -> int:
        return max(0, self.file_size - self.valid_end)

    @property
    def is_torn_tail(self) -> bool:
        return self.stop_reason in TORN_STOP_REASONS

    @property
    def is_corrupt(self) -> bool:
        return self.stop_reason in {
            STOP_BAD_SEGMENT_HEADER,
            STOP_BAD_MAGIC,
            STOP_BAD_LENGTH,
            STOP_CRC_MISMATCH,
        }


def crc32(data: bytes, initial: int = 0) -> int:
    return zlib.crc32(data, initial) & 0xFFFFFFFF


def encode_segment_header(segment_id: int, created_ns: int, flags: int = 0) -> bytes:
    header = SEGMENT_HEADER_STRUCT.pack(
        SEGMENT_MAGIC,
        SEGMENT_FORMAT_VERSION,
        segment_id,
        created_ns,
        flags,
    )
    return header + SEGMENT_HEADER_CRC_STRUCT.pack(crc32(header))


def decode_segment_header(data: bytes) -> SegmentHeader:
    if len(data) < SEGMENT_HEADER_TOTAL:
        raise ValueError("segment header is truncated")
    header = data[:SEGMENT_HEADER_BYTES]
    expected_crc = SEGMENT_HEADER_CRC_STRUCT.unpack_from(
        data, SEGMENT_HEADER_BYTES
    )[0]
    if crc32(header) != expected_crc:
        raise ValueError("segment header CRC mismatch")
    magic, version, segment_id, created_ns, flags = SEGMENT_HEADER_STRUCT.unpack(
        header
    )
    if magic != SEGMENT_MAGIC:
        raise ValueError("bad segment magic")
    if version != SEGMENT_FORMAT_VERSION:
        raise ValueError(f"unsupported segment version {version}")
    return SegmentHeader(segment_id, created_ns, flags)


def encode_record(lsn: int, segment_id: int, payload: bytes) -> bytes:
    header = FRAME_HEADER_STRUCT.pack(
        RECORD_MAGIC, lsn, segment_id, len(payload)
    )
    crc = crc32(header)
    crc = crc32(payload, crc)
    return header + payload + FRAME_CRC_STRUCT.pack(crc)


def decode_record_frame(
    frame: bytes, offset: int, *, verify_crc: bool = True
) -> Record:
    if len(frame) < FRAME_HEADER_BYTES + FRAME_CRC_BYTES:
        raise ValueError("record frame is too short")
    magic, lsn, segment_id, payload_len = FRAME_HEADER_STRUCT.unpack_from(frame)
    if magic != RECORD_MAGIC:
        raise ValueError("bad record magic")
    expected_size = FRAME_HEADER_BYTES + payload_len + FRAME_CRC_BYTES
    if len(frame) != expected_size:
        raise ValueError("record frame length mismatch")
    payload = frame[FRAME_HEADER_BYTES : FRAME_HEADER_BYTES + payload_len]
    stored_crc = FRAME_CRC_STRUCT.unpack_from(
        frame, FRAME_HEADER_BYTES + payload_len
    )[0]
    if verify_crc and crc32(frame[: FRAME_HEADER_BYTES + payload_len]) != stored_crc:
        raise ValueError("record CRC mismatch")
    return Record(lsn, segment_id, offset, payload, expected_size)


def scan_segment(
    path: str, *, max_payload: int = DEFAULT_MAX_PAYLOAD
) -> SegmentScan:
    """Scan one segment and return its verified committed prefix."""
    import os

    file_size = os.path.getsize(path)
    records: list[Record] = []
    valid_end = 0
    stop_reason = STOP_CLEAN_EOF
    header_valid = False

    with open(path, "rb", buffering=1024 * 1024) as fp:
        header_bytes = fp.read(SEGMENT_HEADER_TOTAL)
        if len(header_bytes) < SEGMENT_HEADER_TOTAL:
            stop_reason = STOP_TRUNCATED_SEGMENT_HEADER
            return SegmentScan(
                path, 0, records, 0, file_size, stop_reason, header_valid
            )
        try:
            segment_header = decode_segment_header(header_bytes)
        except ValueError:
            stop_reason = STOP_BAD_SEGMENT_HEADER
            return SegmentScan(
                path, 0, records, 0, file_size, stop_reason, header_valid
            )
        header_valid = True
        segment_id = segment_header.segment_id
        valid_end = SEGMENT_HEADER_TOTAL
        offset = valid_end

        while offset < file_size:
            frame_header = fp.read(FRAME_HEADER_BYTES)
            if not frame_header:
                stop_reason = STOP_CLEAN_EOF
                break
            if len(frame_header) < FRAME_HEADER_BYTES:
                stop_reason = STOP_TRUNCATED_FRAME_HEADER
                break
            magic, lsn, frame_segment_id, payload_len = (
                FRAME_HEADER_STRUCT.unpack(frame_header)
            )
            if magic != RECORD_MAGIC:
                stop_reason = STOP_BAD_MAGIC
                break
            if payload_len > max_payload:
                stop_reason = STOP_BAD_LENGTH
                break
            tail = fp.read(payload_len + FRAME_CRC_BYTES)
            if len(tail) < payload_len + FRAME_CRC_BYTES:
                stop_reason = STOP_TRUNCATED_FRAME
                break
            frame = frame_header + tail
            try:
                record = decode_record_frame(frame, offset)
            except ValueError:
                stop_reason = STOP_CRC_MISMATCH
                break
            if record.lsn != lsn or record.segment_id != frame_segment_id:
                stop_reason = STOP_CRC_MISMATCH
                break
            records.append(record)
            offset += len(frame)
            valid_end = offset

    return SegmentScan(
        path, segment_id, records, valid_end, file_size, stop_reason, header_valid
    )


def iter_segment_paths(root: str) -> Iterator[str]:
    import os
    import re

    pattern = re.compile(r"^seg-(\d{12})\.wal$")
    entries = []
    for name in os.listdir(root):
        match = pattern.match(name)
        if match:
            entries.append((int(match.group(1)), os.path.join(root, name)))
    for segment_id, path in sorted(entries):
        yield path
