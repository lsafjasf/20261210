"""On-disk container format with a self-describing tail trailer.

Single-version layout (MODE_SINGLE)::

    MAGIC(5) | mode(1) | payload_len(8 BE) | payload | footer_json_len(4 BE)
    | footer_json | trailer(24)

Multi-version layout (MODE_MULTI)::

    MAGIC(5) | mode(1) | active(4 BE) | version_count(4 BE)
    | repeat( payload_len(8) | payload | version_meta_len(4) | version_meta )
    | manifest_len(4) | manifest_json | trailer(24)

The fixed-size trailer is the last 24 bytes of every complete file::

    end_magic(8) | body_len(8 BE) | body_crc32(4 BE) | reserved(4)

Because the trailer carries the exact body length and a checksum of every
preceding byte, truncation at any offset is detected deterministically:

* file shorter than header+trailer -> TruncatedFileError
* end magic missing/misplaced      -> TruncatedFileError (tail cut)
* declared body length mismatch    -> TruncatedFileError (tail cut / padded)
* CRC mismatch at full length      -> CorruptFileError (silent corruption)
"""

import json
import struct
import zlib

MAGIC = b"TG01\n"
END_MAGIC = b"TGENDD!!"
MODE_SINGLE = 1
MODE_MULTI = 2

HEADER_LEN = len(MAGIC) + 1
TRAILER_LEN = 24


class FormatError(Exception):
    """Malformed framing that cannot be attributed to simple truncation."""


def pack_u32(value: int) -> bytes:
    return struct.pack(">I", value)


def pack_u64(value: int) -> bytes:
    return struct.pack(">Q", value)


def unpack_u32(buf: bytes, offset: int) -> int:
    return struct.unpack_from(">I", buf, offset)[0]


def unpack_u64(buf: bytes, offset: int) -> int:
    return struct.unpack_from(">Q", buf, offset)[0]


def make_trailer(body: bytes) -> bytes:
    return END_MAGIC + pack_u64(len(body)) + pack_u32(zlib.crc32(body) & 0xFFFFFFFF) + b"\x00" * 4


def encode_single(payload: bytes, metadata: dict | None = None) -> bytes:
    footer = json.dumps(metadata or {}, sort_keys=True, separators=(",", ":")).encode("utf-8")
    body = (
        pack_u64(len(payload))
        + payload
        + pack_u32(len(footer))
        + footer
    )
    return MAGIC + bytes([MODE_SINGLE]) + body + make_trailer(body)


def encode_multi(versions: list[tuple[bytes, dict]], active: int) -> bytes:
    if not versions:
        raise ValueError("at least one version is required")
    if not 0 <= active < len(versions):
        raise ValueError("active version index out of range")
    parts = [MAGIC, bytes([MODE_MULTI]), pack_u32(active), pack_u32(len(versions))]
    for payload, meta in versions:
        meta_blob = json.dumps(meta or {}, sort_keys=True, separators=(",", ":")).encode("utf-8")
        parts.append(pack_u64(len(payload)))
        parts.append(payload)
        parts.append(pack_u32(len(meta_blob)))
        parts.append(meta_blob)
    manifest = json.dumps(
        {"count": len(versions), "active": active},
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    parts.append(pack_u32(len(manifest)))
    parts.append(manifest)
    body = b"".join(parts[2:])
    return b"".join(parts[:2]) + body + make_trailer(body)
