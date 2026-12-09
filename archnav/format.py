"""On-disk frame format for archnav archives.

Layout of a single entry frame (all multi-byte integers are little-endian)::

    offset  size  field
    0       4     magic            = b"ANAE"
    4       1     version          = 1
    5       1     reserved         = 0
    6       4     total_frame_size = header + name + data
    10      4     name_len
    14      8     data_len
    22      8     frame_offset     absolute offset of this frame
    30      4     payload_crc32    CRC32 over name_bytes + data
    34      4     sequence         monotonic per-entry sequence number
    38      4     header_crc32     CRC32 over bytes[0:38]
    42      2     flags
    44      2     reserved2        = 0
    46      2     padding          = 0 (fills the 48-byte header)
    48      ...   name_bytes (utf-8) followed by data_bytes
    48      ...   name_bytes (utf-8) followed by data_bytes

Frames are self-describing: given a byte offset, a reader can validate the
magic and the header CRC, then jump ``total_frame_size`` bytes forward.  This
is what powers directory local-navigation without relying on the tail index.
"""

from __future__ import annotations

import struct
import zlib
from dataclasses import dataclass

MAGIC = b"ANAE"
TAIL_MAGIC = b"ANAI"
VERSION = 1
HEADER_SIZE = 48
TAIL_FOOTER_SIZE = 32

# Sanity caps so a corrupt length field cannot drive an unbounded allocation.
MAX_NAME_LEN = 4 * 1024 * 1024  # 4 MiB
MAX_DATA_LEN = 16 * 1024 * 1024 * 1024  # 16 TiB; practically the file size

# CRC32 in the header covers the first 38 bytes (everything before the CRC).
_HEADER_CRC_END = 38


class ArchiveFormatError(ValueError):
    """Raised for structurally invalid bytes (bad magic, CRC, lengths...)."""


def crc32_bytes(data: bytes, crc: int = 0) -> int:
    """Return the unsigned CRC32 of ``data`` (chainable via ``crc``)."""

    return zlib.crc32(data, crc) & 0xFFFFFFFF


@dataclass(frozen=True)
class EntryFrame:
    """Parsed, fully validated entry frame header."""

    offset: int
    total_frame_size: int
    name_len: int
    data_len: int
    payload_crc32: int
    sequence: int
    flags: int

    @property
    def payload_offset(self) -> int:
        return self.offset + HEADER_SIZE

    @property
    def name_end(self) -> int:
        return self.payload_offset + self.name_len

    @property
    def end_offset(self) -> int:
        return self.offset + self.total_frame_size


def encode_entry_header(
    name_len: int,
    data_len: int,
    frame_offset: int,
    payload_crc: int,
    sequence: int,
    flags: int = 0,
) -> bytes:
    """Serialize one 48-byte entry header with a correct header CRC."""

    total = HEADER_SIZE + name_len + data_len
    crc_input = struct.pack(
        "<4sBBIIQQII",
        MAGIC,
        VERSION,
        0,
        total,
        name_len,
        data_len,
        frame_offset,
        payload_crc & 0xFFFFFFFF,
        sequence,
    )
    if len(crc_input) != _HEADER_CRC_END:
        raise ArchiveFormatError("internal header layout error")
    header_crc = crc32_bytes(crc_input)
    header = crc_input + struct.pack("<IHH", header_crc, flags, 0) + b"\x00\x00"
    if len(header) != HEADER_SIZE:
        raise ArchiveFormatError("internal header size error")
    return header


def parse_entry_header(
    block: bytes,
    offset: int,
    file_size: int,
    check_embedded_offset: bool = True,
) -> EntryFrame:
    """Parse and validate a 48-byte header ``block`` found at ``offset``.

    Raises :class:`ArchiveFormatError` with a precise reason on any failure.
    """

    if len(block) != HEADER_SIZE:
        raise ArchiveFormatError(
            f"header at offset {offset} needs {HEADER_SIZE} bytes, "
            f"got {len(block)}"
        )
    if offset < 0 or offset + HEADER_SIZE > file_size:
        raise ArchiveFormatError(
            f"header at offset {offset} is truncated "
            f"(need {HEADER_SIZE} bytes, file size {file_size})"
        )
    if block[0:4] != MAGIC:
        raise ArchiveFormatError(
            f"bad magic at offset {offset}: {block[0:4]!r}"
        )
    if block[4] != VERSION:
        raise ArchiveFormatError(
            f"unsupported version {block[4]} at offset {offset}"
        )
    stored_header_crc = struct.unpack_from("<I", block, 38)[0]
    if crc32_bytes(block[:_HEADER_CRC_END]) != stored_header_crc:
        raise ArchiveFormatError(
            f"header CRC mismatch at offset {offset} "
            f"(stored {stored_header_crc:#010x})"
        )
    (
        magic,
        version,
        reserved,
        total,
        name_len,
        data_len,
        frame_offset,
        payload_crc,
        sequence,
    ) = struct.unpack("<4sBBIIQQII", block[:_HEADER_CRC_END])
    del magic, version, reserved
    flags = struct.unpack_from("<H", block, 42)[0]
    if check_embedded_offset and frame_offset != offset:
        raise ArchiveFormatError(
            f"embedded frame offset {frame_offset} != actual offset {offset}"
        )
    if name_len > MAX_NAME_LEN:
        raise ArchiveFormatError(
            f"name_len {name_len} exceeds cap at offset {offset}"
        )
    if data_len > MAX_DATA_LEN:
        raise ArchiveFormatError(
            f"data_len {data_len} exceeds cap at offset {offset}"
        )
    expected_total = HEADER_SIZE + name_len + data_len
    if total != expected_total:
        raise ArchiveFormatError(
            f"total_frame_size {total} inconsistent with lengths "
            f"{expected_total} at offset {offset}"
        )
    if offset + total > file_size:
        raise ArchiveFormatError(
            f"frame at offset {offset} truncated: needs {total} bytes, "
            f"only {file_size - offset} available"
        )
    return EntryFrame(
        offset=offset,
        total_frame_size=total,
        name_len=name_len,
        data_len=data_len,
        payload_crc32=payload_crc,
        sequence=sequence,
        flags=flags,
    )
@dataclass(frozen=True)
class TailIndex:
    """Footer describing the tail-index region at the end of the archive."""

    index_offset: int
    index_size: int
    entry_count: int
    index_crc32: int


_TAIL_RECORD = struct.Struct("<QIIQ")  # frame_offset, total_size, seq, payload_crc
TAIL_RECORD_SIZE = _TAIL_RECORD.size


def encode_tail_record(
    frame_offset: int, total_size: int, sequence: int, payload_crc: int
) -> bytes:
    return _TAIL_RECORD.pack(
        frame_offset, total_size, sequence, payload_crc & 0xFFFFFFFF
    )


def decode_tail_record(buf: bytes, at: int) -> tuple[int, int, int, int]:
    return _TAIL_RECORD.unpack_from(buf, at)


def encode_tail_footer(
    index_offset: int, index_size: int, entry_count: int, index_crc: int
) -> bytes:
    """Serialize the fixed 32-byte tail-index footer."""

    body = struct.pack(
        "<Q Q I I", index_offset, index_size, entry_count, index_crc
    )
    return TAIL_MAGIC + bytes([VERSION]) + b"\x00" + b"\x00\x00" + body


def parse_tail_footer(block: bytes, file_size: int) -> TailIndex:
    """Validate the 32-byte tail footer block read from end-of-archive."""

    if file_size < TAIL_FOOTER_SIZE:
        raise ArchiveFormatError("archive smaller than tail footer")
    if len(block) != TAIL_FOOTER_SIZE:
        raise ArchiveFormatError(
            f"tail footer must be {TAIL_FOOTER_SIZE} bytes, got {len(block)}"
        )
    if block[0:4] != TAIL_MAGIC:
        raise ArchiveFormatError(
            f"bad tail magic at offset {file_size - TAIL_FOOTER_SIZE}: "
            f"{block[0:4]!r}"
        )
    if block[4] != VERSION:
        raise ArchiveFormatError(
            f"unsupported tail version {block[4]}"
        )
    index_offset, index_size, entry_count, index_crc = struct.unpack_from(
        "<Q Q I I", block, 8
    )
    if index_size % TAIL_RECORD_SIZE != 0:
        raise ArchiveFormatError(
            f"tail index size {index_size} is not a record multiple"
        )
    if index_offset + index_size + TAIL_FOOTER_SIZE != file_size:
        raise ArchiveFormatError(
            "tail index region does not end exactly at the footer"
        )
    if index_size // TAIL_RECORD_SIZE != entry_count:
        raise ArchiveFormatError(
            f"tail entry_count {entry_count} disagrees with region size"
        )
    return TailIndex(index_offset, index_size, entry_count, index_crc)
