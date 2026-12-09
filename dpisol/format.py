"""Binary constants and parsing for the ``DPGISO01`` fixture container.

Layout::

    global header (32 bytes)
    repeated:
        page header (132 bytes)
        page payload (page_header.payload_len bytes)

Page header fields are little-endian.  The 4-byte field at offset 28 is
``CRC32(page_header[0:28])``.  The 32 bytes at offset 32 are the logical
SHA-256 of the verified output: raw payload for dictionary/data pages and
expanded bytes for reference pages.
"""

from __future__ import annotations

import struct
import zlib
from dataclasses import dataclass, field

from .errors import FormatError

ARCHIVE_MAGIC = b"DPGISO01"
PAGE_MAGIC = b"DPPAGE01"
DENT_MAGIC = b"DENT"

GLOBAL_HEADER_SIZE = 32
PAGE_HEADER_SIZE = 132
HEADER_CRC_COVERED_SIZE = 28

KIND_DICTIONARY = 1
KIND_REFERENCE = 2
KIND_DATA = 3

ROLE_BY_KIND = {
    KIND_DICTIONARY: "dictionary",
    KIND_REFERENCE: "reference",
    KIND_DATA: "data",
}

STATUS_HEALTHY = "healthy"
STATUS_OWN_CORRUPTION = "failed_own_corruption"
STATUS_HEADER_CORRUPTION = "failed_header_corruption"
STATUS_DEPENDENCY_ISOLATION = "failed_dependency_isolation"
STATUS_DECODE_FAILURE = "failed_decode"


def crc32_bytes(data: bytes, initial: int = 0) -> int:
    return zlib.crc32(data, initial) & 0xFFFFFFFF


@dataclass(frozen=True)
class ArchiveHeader:
    magic: bytes
    version: int
    header_size: int
    page_count: int
    global_crc: int


@dataclass
class PageHeader:
    index: int
    offset: int
    magic: bytes
    page_id: int
    kind: int
    header_size: int
    payload_len: int
    flags: int
    payload_crc: int
    header_crc: int
    logical_sha256: bytes
    dependencies: tuple[int, ...] = field(default_factory=tuple)
    header_crc_valid: bool = False

    @property
    def payload_offset(self) -> int:
        return self.offset + self.header_size

    @property
    def role(self) -> str:
        return ROLE_BY_KIND.get(self.kind, f"unknown_{self.kind}")

    @property
    def logical_sha_hex(self) -> str:
        return self.logical_sha256.hex()


def parse_archive_header(buffer: bytes) -> ArchiveHeader:
    if len(buffer) < GLOBAL_HEADER_SIZE:
        raise FormatError("archive header is truncated")
    magic = buffer[:8]
    if magic != ARCHIVE_MAGIC:
        raise FormatError(f"bad archive magic: {magic!r}")
    version, header_size, page_count = struct.unpack_from("<HHI", buffer, 8)
    global_crc = struct.unpack_from("<I", buffer, 20)[0]
    return ArchiveHeader(magic, version, header_size, page_count, global_crc)


def parse_page_header(buffer: bytes, *, index: int, offset: int) -> PageHeader:
    if len(buffer) < PAGE_HEADER_SIZE:
        raise FormatError(f"page header at offset {offset} is truncated")
    magic = buffer[:8]
    if magic != PAGE_MAGIC:
        raise FormatError(f"bad page magic at offset {offset}: {magic!r}")

    page_id, kind, header_size, payload_len = struct.unpack_from("<IHHI", buffer, 8)
    flags = struct.unpack_from("<I", buffer, 20)[0]
    payload_crc = struct.unpack_from("<I", buffer, 24)[0]
    header_crc = struct.unpack_from("<I", buffer, 28)[0]
    logical_sha = buffer[32:64]
    dependency_count = struct.unpack_from("<I", buffer, 64)[0]

    dependency_end = 68 + dependency_count * 4
    if dependency_end > PAGE_HEADER_SIZE:
        raise FormatError(
            f"page {page_id} has {dependency_count} dependencies but header is only "
            f"{PAGE_HEADER_SIZE} bytes"
        )
    dependencies = tuple(
        struct.unpack_from("<I", buffer, 68 + dependency_index * 4)[0]
        for dependency_index in range(dependency_count)
    )

    header_crc_valid = crc32_bytes(buffer[:HEADER_CRC_COVERED_SIZE]) == header_crc
    if header_size != PAGE_HEADER_SIZE:
        raise FormatError(
            f"page {page_id} declares unsupported header size {header_size}; "
            f"expected {PAGE_HEADER_SIZE}"
        )

    return PageHeader(
        index=index,
        offset=offset,
        magic=magic,
        page_id=page_id,
        kind=kind,
        header_size=header_size,
        payload_len=payload_len,
        flags=flags,
        payload_crc=payload_crc,
        header_crc=header_crc,
        logical_sha256=logical_sha,
        dependencies=dependencies,
        header_crc_valid=header_crc_valid,
    )
