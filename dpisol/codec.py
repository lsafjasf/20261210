"""Logical-page codec for the DPISO fixture protocol."""

from __future__ import annotations

import hashlib
import struct
from dataclasses import dataclass
from typing import BinaryIO, Mapping

from .archive import Archive
from .errors import FormatError, ReferenceDecodeError
from .format import KIND_REFERENCE, PageHeader

TOKEN_LITERAL_SLOT = 0x01
COORD_DICTIONARY_ENTRY = 0x02
TOKEN_PREFIX_SIZE = 5
COORDINATE_SIZE = 7


@dataclass(frozen=True)
class MaterializedPage:
    page_id: int
    length: int
    sha256: bytes
    token_count: int = 0


def _expand_reference(
    archive: Archive,
    page: PageHeader,
    dependencies: Mapping[int, PageHeader],
    output: BinaryIO,
) -> MaterializedPage:
    """Expand a reference token stream into its logical page bytes.

    The bundled fixture appends one NUL padding byte after the final fixed
    coordinate; that deterministic terminator is accepted and consumed.
    """
    if len(page.dependencies) != 1:
        raise ReferenceDecodeError(
            f"reference page {page.page_id} has {len(page.dependencies)} dictionary "
            "dependencies; this streaming codec supports one bound dictionary"
        )

    dictionary_id = page.dependencies[0]
    try:
        dictionary_page = dependencies[dictionary_id]
    except KeyError as exc:
        raise ReferenceDecodeError(
            f"reference page {page.page_id} depends on missing page {dictionary_id}"
        ) from exc

    dictionary_layout = archive.dictionary_layout(dictionary_page)
    digest = hashlib.sha256()
    payload_base = page.payload_offset
    payload_length = page.payload_len
    position = 0
    written = 0
    token_count = 0

    while position < payload_length:
        remaining = payload_length - position

        if remaining == 1 and archive.pread(payload_base + position, 1) == b"\x00":
            position += 1
            break

        if remaining < TOKEN_PREFIX_SIZE:
            raise FormatError(
                f"reference page {page.page_id} has a truncated token header at payload offset {position}"
            )

        prefix = archive.pread(payload_base + position, TOKEN_PREFIX_SIZE)
        slot_type, literal_length = struct.unpack("<BI", prefix)
        if slot_type != TOKEN_LITERAL_SLOT:
            raise ReferenceDecodeError(
                f"reference page {page.page_id} has unsupported token type {slot_type} at {position}"
            )

        position += TOKEN_PREFIX_SIZE
        coordinate_start = position + literal_length
        record_end = coordinate_start + COORDINATE_SIZE
        if record_end > payload_length:
            raise FormatError(
                f"reference page {page.page_id} token {token_count} extends past payload"
            )
        if literal_length > payload_length:
            raise ReferenceDecodeError(
                f"reference page {page.page_id} token {token_count} declares an impossible literal length"
            )

        archive.copy_range(
            output,
            payload_base + position,
            literal_length,
            sha256=digest,
        )
        written += literal_length
        position = coordinate_start

        coordinate = archive.pread(payload_base + position, COORDINATE_SIZE)
        coordinate_type = coordinate[0]
        _reserved = struct.unpack_from("<H", coordinate, 1)[0]
        entry_index = struct.unpack_from("<H", coordinate, 3)[0]
        _flags = struct.unpack_from("<H", coordinate, 5)[0]
        position += COORDINATE_SIZE

        if coordinate_type != COORD_DICTIONARY_ENTRY:
            raise ReferenceDecodeError(
                f"reference page {page.page_id} token {token_count} has unsupported coordinate type {coordinate_type}"
            )

        archive.copy_dictionary_entry(
            dictionary_page,
            entry_index,
            output,
            sha256=digest,
        )
        written += dictionary_layout.entry_size
        token_count += 1

    if position != payload_length:
        raise FormatError(f"reference page {page.page_id} was not fully consumed")

    return MaterializedPage(page.page_id, written, digest.digest(), token_count)


def materialize_logical_page(
    archive: Archive,
    page: PageHeader,
    dependencies: Mapping[int, PageHeader],
    output: BinaryIO,
) -> MaterializedPage:
    """Write the verified logical representation of one healthy page."""
    if page.kind == KIND_REFERENCE:
        return _expand_reference(archive, page, dependencies, output)

    digest = hashlib.sha256()
    archive.copy_range(
        output,
        page.payload_offset,
        page.payload_len,
        sha256=digest,
    )
    return MaterializedPage(page.page_id, page.payload_len, digest.digest(), 0)
