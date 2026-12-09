"""On-disk format for integrity-gated binary blocks."""

from __future__ import annotations

import struct
import zlib
from pathlib import Path
from typing import BinaryIO, Iterable, Optional, Union

from .errors import BlockSizeError, FileHeaderError, TruncatedError

FILE_MAGIC = b"BGAT"
BLOCK_MAGIC = b"BLK1"
FOOTER_MAGIC = b"END1"
FORMAT_VERSION = 1

MAX_BLOCK_SIZE = 64 * 1024 * 1024

# CRC covers every preceding field in the fixed-size record.
FILE_HEADER = struct.Struct("<4sBBH")
FILE_HEADER_CRC = struct.Struct("<I")
FILE_HEADER_SIZE = FILE_HEADER.size + FILE_HEADER_CRC.size

BLOCK_HEADER = struct.Struct("<4sQII")
BLOCK_HEADER_CRC = struct.Struct("<I")
BLOCK_HEADER_SIZE = BLOCK_HEADER.size + BLOCK_HEADER_CRC.size
BLOCK_RECORD = struct.Struct("<4sQIII")

FILE_FOOTER = struct.Struct("<4sQQ")
FILE_FOOTER_CRC = struct.Struct("<I")
FILE_FOOTER_SIZE = FILE_FOOTER.size + FILE_FOOTER_CRC.size
FOOTER_RECORD = struct.Struct("<4sQQI")


crc32 = zlib.crc32


def encode_file_header() -> bytes:
    body = FILE_HEADER.pack(FILE_MAGIC, FORMAT_VERSION, 0, FILE_HEADER_SIZE)
    return body + FILE_HEADER_CRC.pack(crc32(body))


def encode_block_header(index: int, payload: bytes) -> bytes:
    body = BLOCK_HEADER.pack(BLOCK_MAGIC, index, len(payload), crc32(payload))
    return body + BLOCK_HEADER_CRC.pack(crc32(body))


def encode_footer(block_count: int, total_payload: int) -> bytes:
    body = FILE_FOOTER.pack(FOOTER_MAGIC, block_count, total_payload)
    return body + FILE_FOOTER_CRC.pack(crc32(body))


class BinaryBlockWriter:
    """Streaming writer. A valid footer is emitted only on clean close."""

    def __init__(
        self,
        target: Union[str, Path, BinaryIO],
        *,
        max_block_size: int = MAX_BLOCK_SIZE,
    ) -> None:
        if max_block_size <= 0:
            raise ValueError("max_block_size must be positive")
        self._owns_file = isinstance(target, (str, Path))
        self._file: BinaryIO = (
            open(target, "wb") if self._owns_file else target
        )
        self.max_block_size = max_block_size
        self._count = 0
        self._total_payload = 0
        self._offset = FILE_HEADER_SIZE
        self._closed = False
        self._failed = False
        self._file.write(encode_file_header())

    def __enter__(self) -> "BinaryBlockWriter":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        if exc_type is None:
            self.close()
        else:
            self.abort()

    @property
    def block_count(self) -> int:
        return self._count

    @property
    def total_payload_bytes(self) -> int:
        return self._total_payload

    def add(self, payload: Union[bytes, bytearray, memoryview]) -> int:
        if self._closed:
            raise ValueError("writer is closed")
        data = bytes(payload)
        if len(data) > self.max_block_size:
            raise BlockSizeError(
                f"payload exceeds {self.max_block_size} bytes",
                offset=self._offset,
                block_index=self._count,
            )
        header = encode_block_header(self._count, data)
        self._file.write(header)
        self._file.write(data)
        index = self._count
        self._count += 1
        self._total_payload += len(data)
        self._offset += len(header) + len(data)
        return index

    def close(self) -> None:
        if self._closed:
            return
        if self._failed:
            raise ValueError("writer was aborted")
        self._file.write(encode_footer(self._count, self._total_payload))
        if hasattr(self._file, "flush"):
            self._file.flush()
        if self._owns_file:
            self._file.close()
        self._closed = True

    def abort(self) -> None:
        if self._closed:
            return
        self._failed = True
        if self._owns_file:
            self._file.close()
        self._closed = True


def write_blocks(
    target: Union[str, Path, BinaryIO],
    blocks: Iterable[Union[bytes, bytearray, memoryview]],
    *,
    max_block_size: int = MAX_BLOCK_SIZE,
) -> int:
    with BinaryBlockWriter(target, max_block_size=max_block_size) as writer:
        for payload in blocks:
            writer.add(payload)
    return writer.block_count


def _require_bytes(
    source: BinaryIO,
    size: int,
    *,
    offset: int,
    block_index: Optional[int] = None,
    payload_offset: Optional[int] = None,
) -> bytes:
    data = source.read(size)
    if len(data) != size:
        raise TruncatedError(
            f"expected {size} bytes at offset {offset}, got {len(data)}",
            offset=offset,
            block_index=block_index,
            payload_offset=payload_offset,
        )
    return data


def parse_file_header(source: BinaryIO) -> None:
    offset = 0
    raw = _require_bytes(source, FILE_HEADER_SIZE, offset=offset)
    body = raw[: FILE_HEADER.size]
    stored = FILE_HEADER_CRC.unpack_from(raw, FILE_HEADER.size)[0]
    if crc32(body) != stored:
        raise FileHeaderError(
            "file header checksum mismatch",
            offset=offset,
        )
    magic, version, _flags, header_size = FILE_HEADER.unpack(body)
    if magic != FILE_MAGIC:
        raise FileHeaderError("bad file magic", offset=offset)
    if version != FORMAT_VERSION:
        raise FileHeaderError(
            f"unsupported format version {version}",
            offset=offset,
        )
    if header_size != FILE_HEADER_SIZE:
        raise FileHeaderError(
            f"bad file header size {header_size}",
            offset=offset,
        )
