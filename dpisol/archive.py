"""Streaming, random-access reader for DPISO archives."""

from __future__ import annotations

import hashlib
import os
import struct
import zlib
from pathlib import Path
from typing import BinaryIO, Iterator

from .errors import FormatError, ReferenceDecodeError
from .format import (
    DENT_MAGIC,
    GLOBAL_HEADER_SIZE,
    PAGE_HEADER_SIZE,
    PageHeader,
    parse_archive_header,
    parse_page_header,
)

DEFAULT_CHUNK_SIZE = 1024 * 1024


class DictionaryLayout:
    """Fixed DENT record layout inside a dictionary page payload."""

    __slots__ = ("entry_size", "record_size", "entry_count")

    def __init__(self, entry_size: int, entry_count: int) -> None:
        self.entry_size = entry_size
        self.record_size = 16 + entry_size
        self.entry_count = entry_count


class Archive:
    """A read-only DPISO archive.

    The underlying descriptor uses ``pread`` so scans and page recovery can
    share one handle safely.  Every data movement is chunked; memory use is
    bounded by ``chunk_size`` plus small header/metadata objects.
    """

    def __init__(self, path: str | os.PathLike[str], chunk_size: int = DEFAULT_CHUNK_SIZE) -> None:
        self.path = Path(path)
        self.chunk_size = max(64 * 1024, int(chunk_size))
        self._fd = os.open(self.path, os.O_RDONLY)
        self._size = os.fstat(self._fd).st_size
        self._archive_header = None
        self._pages: list[PageHeader] | None = None
        self._pages_by_id: dict[int, PageHeader] = {}
        self._dict_layouts: dict[int, DictionaryLayout] = {}

    @property
    def size(self) -> int:
        return self._size

    def close(self) -> None:
        fd = getattr(self, "_fd", None)
        if fd is not None and fd >= 0:
            os.close(fd)
            self._fd = -1

    def __enter__(self) -> "Archive":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()

    def pread(self, offset: int, length: int) -> bytes:
        if length < 0 or offset < 0:
            raise ValueError("invalid pread range")
        if length == 0:
            return b""
        chunk = os.pread(self._fd, length, offset)
        if len(chunk) != length:
            raise EOFError(f"short read at offset {offset}: wanted {length}, got {len(chunk)}")
        return chunk

    def archive_header(self):
        if self._archive_header is None:
            self._archive_header = parse_archive_header(self.pread(0, GLOBAL_HEADER_SIZE))
        return self._archive_header

    def scan(self) -> list[PageHeader]:
        if self._pages is not None:
            return list(self._pages)

        archive_header = self.archive_header()
        pages: list[PageHeader] = []
        offset = archive_header.header_size

        for index in range(archive_header.page_count):
            header_buffer = self.pread(offset, PAGE_HEADER_SIZE)
            page = parse_page_header(header_buffer, index=index, offset=offset)
            pages.append(page)
            self._pages_by_id[page.page_id] = page
            offset = page.payload_offset + page.payload_len

        if offset != self._size:
            raise FormatError(
                f"archive layout ends at {offset} but file size is {self._size} "
                f"({self._size - offset} trailing bytes)"
            )

        self._pages = pages
        return list(pages)

    def pages(self) -> list[PageHeader]:
        return self.scan()

    def get_page(self, page_id: int) -> PageHeader:
        if not self._pages_by_id:
            self.scan()
        try:
            return self._pages_by_id[page_id]
        except KeyError as exc:
            raise KeyError(f"page {page_id} is not indexed in {self.path}") from exc

    def iter_range(self, offset: int, length: int, chunk_size: int | None = None) -> Iterator[bytes]:
        chunk_size = self.chunk_size if chunk_size is None else max(1024, chunk_size)
        remaining = length
        position = offset
        while remaining > 0:
            chunk_length = min(chunk_size, remaining)
            chunk = self.pread(position, chunk_length)
            yield chunk
            position += len(chunk)
            remaining -= len(chunk)

    def copy_range(
        self,
        output: BinaryIO,
        offset: int,
        length: int,
        *,
        sha256: "hashlib._Hash | None" = None,
        crc32_initial: int = 0,
    ) -> int:
        crc = crc32_initial & 0xFFFFFFFF
        for chunk in self.iter_range(offset, length):
            output.write(chunk)
            if sha256 is not None:
                sha256.update(chunk)
            crc = zlib.crc32(chunk, crc) & 0xFFFFFFFF
        return crc

    def payload_crc_ok(self, page: PageHeader) -> bool:
        actual = self.copy_range(
            _NullSink(), page.payload_offset, page.payload_len, crc32_initial=0
        )
        return actual == page.payload_crc

    def payload_sha256(self, page: PageHeader) -> bytes:
        digest = hashlib.sha256()
        self.copy_range(_NullSink(), page.payload_offset, page.payload_len, sha256=digest)
        return digest.digest()

    def dictionary_layout(self, page: PageHeader) -> DictionaryLayout:
        cached = self._dict_layouts.get(page.page_id)
        if cached is not None:
            return cached

        header = self.pread(page.payload_offset, 16)
        if header[:4] != DENT_MAGIC:
            raise FormatError(
                f"dictionary page {page.page_id} does not start with DENT records: {header[:4]!r}"
            )
        entry_id, entry_size, _entry_crc = struct.unpack_from("<III", header, 4)
        if entry_id != 0 or entry_size <= 0 or entry_size > 512 * 1024 * 1024:
            raise FormatError(f"dictionary page {page.page_id} has invalid first DENT header")
        record_size = 16 + entry_size
        entry_count, remainder = divmod(page.payload_len, record_size)
        if remainder != 0 or entry_count <= 0:
            raise FormatError(
                f"dictionary page {page.page_id} payload is not a whole number of DENT records"
            )
        layout = DictionaryLayout(entry_size, entry_count)
        self._dict_layouts[page.page_id] = layout
        return layout

    def copy_dictionary_entry(
        self,
        dictionary_page: PageHeader,
        entry_index: int,
        output: BinaryIO,
        *,
        sha256: "hashlib._Hash | None" = None,
    ) -> None:
        layout = self.dictionary_layout(dictionary_page)
        if entry_index < 0 or entry_index >= layout.entry_count:
            raise ReferenceDecodeError(
                f"dictionary page {dictionary_page.page_id} has no entry {entry_index} "
                f"(count={layout.entry_count})"
            )

        record_offset = dictionary_page.payload_offset + entry_index * layout.record_size
        entry_header = self.pread(record_offset, 16)
        magic, stored_id, body_size, stored_crc = struct.unpack_from("<4sIII", entry_header, 0)
        if magic != DENT_MAGIC or stored_id != entry_index or body_size != layout.entry_size:
            raise ReferenceDecodeError(
                f"dictionary coordinate {dictionary_page.page_id}:{entry_index} points to an invalid DENT record"
            )

        body_offset = record_offset + 16
        actual_crc = self.copy_range(
            output, body_offset, body_size, sha256=sha256, crc32_initial=0
        )
        if actual_crc != stored_crc:
            raise ReferenceDecodeError(
                f"dictionary entry {dictionary_page.page_id}:{entry_index} CRC mismatch"
            )


class _NullSink(BinaryIO):
    """A write-only sink that discards bytes (used for checksums)."""

    def write(self, data: bytes) -> int:  # type: ignore[override]
        return len(data)

    def writable(self) -> bool:
        return True

    def close(self) -> None:  # pragma: no cover - trivial
        return None
