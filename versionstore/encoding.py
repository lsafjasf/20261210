"""Binary encoding helpers for keys, values and on-disk records.

Records use length-prefixed byte strings so keys/values may contain any byte,
including the tombstone marker encoded separately by the caller.
"""

from __future__ import annotations

import struct

TOMBSTONE = b"\x00"
VALUE = b"\x01"

_U32 = struct.Struct(">I")
_U64 = struct.Struct(">Q")


def encode_u32(value: int) -> bytes:
    return _U32.pack(value)


def decode_u32(buf: bytes, offset: int = 0) -> tuple[int, int]:
    return _U32.unpack_from(buf, offset)[0], offset + 4


def encode_u64(value: int) -> bytes:
    return _U64.pack(value)


def decode_u64(buf: bytes, offset: int = 0) -> tuple[int, int]:
    return _U64.unpack_from(buf, offset)[0], offset + 8


def encode_bytes(data: bytes) -> bytes:
    return _U32.pack(len(data)) + data


def decode_bytes(buf: bytes, offset: int) -> tuple[bytes, int]:
    (length,) = _U32.unpack_from(buf, offset)
    offset += 4
    end = offset + length
    return bytes(buf[offset:end]), end


def encode_entry(key: bytes, seqno: int, value: bytes | None) -> bytes:
    """Encode one versioned key record.

    ``value is None`` denotes a tombstone (a deletion).
    """
    parts = [encode_bytes(key), encode_u64(seqno), TOMBSTONE if value is None else VALUE]
    if value is not None:
        parts.append(encode_bytes(value))
    return b"".join(parts)


def decode_entry(buf: bytes, offset: int) -> tuple[bytes, int, bytes | None, int]:
    key, offset = decode_bytes(buf, offset)
    seqno, offset = decode_u64(buf, offset)
    kind = buf[offset]
    offset += 1
    if kind == TOMBSTONE[0]:
        return key, seqno, None, offset
    value, offset = decode_bytes(buf, offset)
    return key, seqno, value, offset
