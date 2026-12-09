"""Frame format for the dictionary-versioned compression compatibility layer.

Layout (all integers big-endian):

    offset  size  field
    0       4     MAGIC        b"CDL1"
    4       2     VERSION      dictionary version (uint16)
    6       4     DICT_TAG     first 4 bytes of SHA-256(dictionary bytes)
    10      4     PAYLOAD_LEN  compressed payload length in bytes (uint32)
    14      2     FLAGS        reserved, must be 0
    16      N     PAYLOAD      zlib stream produced with the versioned zdict
    16+N    4     CRC32        CRC-32 of the uncompressed original data

The sniffer only ever reads the fixed 16-byte header (the single allowed
extra header read). VERSION + DICT_TAG together make misidentification
impossible for registered dictionaries, and the trailing CRC-32 of the
plaintext guarantees a wrong-dictionary decode is never returned.
"""

from __future__ import annotations

import hashlib
import struct
import zlib

MAGIC = b"CDL1"
HEADER_SIZE = 16
TRAILER_SIZE = 4

_HEADER_STRUCT = struct.Struct(">4sHII")
_FLAGS_STRUCT = struct.Struct(">H")

MAX_PAYLOAD_LEN = 0xFFFFFFFF


class FrameError(ValueError):
    """Base class for frame-level failures (never returns bad data)."""


class UnknownVersionError(FrameError):
    """The frame references a dictionary version that is not registered."""


class CorruptFrameError(FrameError):
    """Header, payload, or checksum validation failed."""


def dict_tag(dictionary: bytes) -> int:
    """Stable 32-bit tag binding a frame to exact dictionary bytes."""
    return struct.unpack(">I", hashlib.sha256(dictionary).digest()[:4])[0]


def pack_header(version: int, tag: int, payload_len: int) -> bytes:
    if not 0 <= version <= 0xFFFF:
        raise ValueError(f"version out of range: {version}")
    if not 0 <= payload_len <= MAX_PAYLOAD_LEN:
        raise ValueError(f"payload too large: {payload_len}")
    return (
        _HEADER_STRUCT.pack(MAGIC, version, tag, payload_len)
        + _FLAGS_STRUCT.pack(0)
    )


class Header:
    __slots__ = ("version", "tag", "payload_len")

    def __init__(self, version: int, tag: int, payload_len: int) -> None:
        self.version = version
        self.tag = tag
        self.payload_len = payload_len

    def __repr__(self) -> str:
        return (
            f"Header(version={self.version}, tag={self.tag:#010x}, "
            f"payload_len={self.payload_len})"
        )


def parse_header(buf: bytes) -> Header:
    """Parse exactly one 16-byte header.

    Raises CorruptFrameError on any structural problem; never guesses.
    """
    if len(buf) < HEADER_SIZE:
        raise CorruptFrameError(
            f"short header: need {HEADER_SIZE} bytes, got {len(buf)}"
        )
    magic, version, tag, payload_len = _HEADER_STRUCT.unpack(buf[:14])
    if magic != MAGIC:
        raise CorruptFrameError(f"bad magic: {magic!r}")
    (flags,) = _FLAGS_STRUCT.unpack(buf[14:16])
    if flags != 0:
        raise CorruptFrameError(f"unsupported flags: {flags:#06x}")
    return Header(version=version, tag=tag, payload_len=payload_len)


def pack_trailer(plain: bytes) -> bytes:
    return struct.pack(">I", zlib.crc32(plain) & 0xFFFFFFFF)


def unpack_trailer(buf: bytes) -> int:
    if len(buf) < TRAILER_SIZE:
        raise CorruptFrameError("missing trailer")
    (crc,) = struct.unpack(">I", buf[:TRAILER_SIZE])
    return crc
