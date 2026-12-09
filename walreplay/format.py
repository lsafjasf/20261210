"""Binary WAL frame format.

Each frame is a 40-byte little-endian header followed by ``key || value``.
The payload CRC protects the variable portion.  The header carries the LSN
needed to order records that arrive out of order.
"""

from __future__ import annotations

import hashlib
import struct
import zlib

from .types import WalRecord

MAGIC = b"WALR"
VERSION = 1
HEADER_SIZE = 40
HEADER_STRUCT = struct.Struct("<4sBBHQQIIII")
MAX_KEY_BYTES = 1 << 20
MAX_VALUE_BYTES = 64 << 20


def encode_record(
    lsn: int,
    txid: int,
    op_index: int,
    key: bytes,
    value: bytes,
    flags: int = 0,
) -> bytes:
    """Encode one complete, checksummed WAL frame."""
    if not 0 <= flags <= 0xFF:
        raise ValueError("flags must fit in one byte")
    if len(key) > MAX_KEY_BYTES or len(value) > MAX_VALUE_BYTES:
        raise ValueError("key/value length exceeds the format limit")
    payload = key + value
    checksum = zlib.crc32(payload) & 0xFFFFFFFF
    header = HEADER_STRUCT.pack(
        MAGIC,
        VERSION,
        flags,
        HEADER_SIZE,
        lsn,
        txid,
        op_index,
        len(key),
        len(value),
        checksum,
    )
    return header + payload


def decode_header(source: bytes, offset: int = 0) -> tuple[int, int, int, int, int, int, int, int]:
    """Return raw header fields or raise ``struct.error``/``ValueError``."""
    if offset < 0 or offset + HEADER_SIZE > len(source):
        raise ValueError("short WAL header")
    fields = HEADER_STRUCT.unpack_from(source, offset)
    magic, version, flags, header_len, lsn, txid, op_index, key_len, value_len, crc = fields
    if magic != MAGIC or version != VERSION or header_len != HEADER_SIZE:
        raise ValueError("invalid WAL header")
    if key_len > MAX_KEY_BYTES or value_len > MAX_VALUE_BYTES:
        raise ValueError("implausible WAL payload length")
    return lsn, txid, op_index, key_len, value_len, crc, flags, header_len


def record_digest(record: WalRecord) -> str:
    return hashlib.sha256(record.payload).hexdigest()


def frame_length(key_len: int, value_len: int) -> int:
    return HEADER_SIZE + key_len + value_len
