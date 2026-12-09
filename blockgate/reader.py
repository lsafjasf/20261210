"""Sequential binary block reader with a fail-closed integrity gate."""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import BinaryIO, Callable, Iterator, Union

from .errors import (
    BlockGateError,
    BlockSizeError,
    FooterError,
    FrameError,
    IntegrityError,
    SequenceError,
    TrailingDataError,
    TruncatedError,
)
from .format import (
    BLOCK_HEADER_SIZE,
    BLOCK_MAGIC,
    BLOCK_RECORD,
    FILE_FOOTER_SIZE,
    FILE_HEADER_SIZE,
    FOOTER_MAGIC,
    FOOTER_RECORD,
    MAX_BLOCK_SIZE,
    parse_file_header,
    crc32,
)


@dataclass(frozen=True, slots=True)
class VerifiedBlock:
    """A block whose header and complete payload passed validation."""

    index: int
    offset: int
    payload_offset: int
    payload: bytes
    crc32: int


@dataclass(slots=True)
class ReadReport:
    blocks_verified: int = 0
    bytes_verified: int = 0
    blocks_seen: int = 0
    errors: list[BlockGateError] = field(default_factory=list)
    complete: bool = False
    elapsed_ns: int = 0


BlockHandler = Callable[[VerifiedBlock], object]


class BinaryBlockReader:
    """Read a block stream and release payloads only after full verification."""

    def __init__(
        self,
        source: Union[str, Path, BinaryIO],
        *,
        max_block_size: int = MAX_BLOCK_SIZE,
    ) -> None:
        if max_block_size <= 0:
            raise ValueError("max_block_size must be positive")
        self._owns_source = isinstance(source, (str, Path))
        self._source: BinaryIO = (
            open(source, "rb") if self._owns_source else source
        )
        self.max_block_size = max_block_size
        self._cursor = 0
        self._started = False
        self._closed = False
        self.errors: list[BlockGateError] = []
        self._report = ReadReport()

    def __enter__(self) -> "BinaryBlockReader":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    @property
    def report(self) -> ReadReport:
        return self._report

    def close(self) -> None:
        if self._closed:
            return
        if self._owns_source:
            self._source.close()
        self._closed = True

    def __iter__(self) -> Iterator[VerifiedBlock]:
        return self.iter_verified_blocks()

    def _read_footer(
        self, raw: bytes, seen_count: int, total_payload: int
    ) -> None:
        start = self._cursor
        body = raw[: FILE_FOOTER_SIZE - 4]
        magic, block_count, payload_bytes, stored = FOOTER_RECORD.unpack(raw)
        if crc32(body) != stored:
            raise FooterError("footer checksum mismatch", offset=start)
        if magic != FOOTER_MAGIC:
            raise FooterError("bad footer magic", offset=start)
        if block_count != seen_count:
            raise FooterError(
                f"footer count {block_count} != seen {seen_count}",
                offset=start,
            )
        if payload_bytes != total_payload:
            raise FooterError(
                f"footer payload bytes {payload_bytes} != {total_payload}",
                offset=start,
            )
        self._cursor += FILE_FOOTER_SIZE
        if self._source.read(1) != b"":
            raise TrailingDataError(
                "trailing bytes after footer",
                offset=self._cursor,
            )

    def iter_verified_blocks(
        self, *, continue_on_payload_error: bool = False
    ) -> Iterator[VerifiedBlock]:
        """Yield fully verified blocks.

        Header/framing failures always stop the stream because the next frame
        cannot be trusted. Payload CRC failures may be skipped safely because
        their validated frame supplies the exact next-block boundary.
        """

        if self._started:
            raise RuntimeError("reader can only be consumed once")
        self._started = True
        started = time.perf_counter_ns()
        report = ReadReport()
        self._report = report
        cursor = FILE_HEADER_SIZE
        expected_index = 0
        total_payload = 0
        seen_count = 0
        verified_count = 0
        verified_bytes = 0

        try:
            parse_file_header(self._source)
            while True:
                record_offset = cursor
                raw = self._source.read(BLOCK_HEADER_SIZE)
                if len(raw) != BLOCK_HEADER_SIZE:
                    raise TruncatedError(
                        f"expected a full record at offset {record_offset}, "
                        f"got {len(raw)} bytes",
                        offset=record_offset,
                        block_index=expected_index,
                    )
                magic, index, payload_size, payload_crc, stored_crc = (
                    BLOCK_RECORD.unpack(raw)
                )
                if magic == FOOTER_MAGIC:
                    self._cursor = cursor
                    self._read_footer(raw, seen_count, total_payload)
                    report.complete = True
                    break
                if magic != BLOCK_MAGIC:
                    raise FrameError(
                        "unknown record magic",
                        offset=record_offset,
                        block_index=expected_index,
                    )
                block_offset = record_offset
                if crc32(raw[: BLOCK_HEADER_SIZE - 4]) != stored_crc:
                    raise FrameError(
                        "block header checksum mismatch",
                        offset=block_offset,
                        block_index=expected_index,
                        payload_offset=block_offset + BLOCK_HEADER_SIZE,
                    )
                if index != expected_index:
                    raise SequenceError(
                        f"expected block index {expected_index}, got {index}",
                        offset=block_offset,
                        block_index=index,
                        payload_offset=block_offset + BLOCK_HEADER_SIZE,
                    )
                if payload_size > self.max_block_size:
                    raise BlockSizeError(
                        f"payload size {payload_size} exceeds "
                        f"{self.max_block_size}",
                        offset=block_offset,
                        block_index=index,
                        payload_offset=block_offset + BLOCK_HEADER_SIZE,
                    )
                cursor += BLOCK_HEADER_SIZE
                payload_offset = block_offset + BLOCK_HEADER_SIZE
                payload = self._source.read(payload_size)
                if len(payload) != payload_size:
                    raise TruncatedError(
                        f"expected {payload_size} payload bytes, got {len(payload)}",
                        offset=block_offset,
                        block_index=index,
                        payload_offset=payload_offset,
                    )
                cursor += payload_size
                seen_count += 1
                total_payload += payload_size

                actual_crc = crc32(payload)
                if actual_crc != payload_crc:
                    error = IntegrityError(
                        "block payload checksum mismatch",
                        offset=block_offset,
                        block_index=index,
                        payload_offset=payload_offset,
                        expected_crc=payload_crc,
                        actual_crc=actual_crc,
                    )
                    report.errors.append(error)
                    self.errors.append(error)
                    if not continue_on_payload_error:
                        raise error
                else:
                    verified = VerifiedBlock(
                        index=index,
                        offset=block_offset,
                        payload_offset=payload_offset,
                        payload=payload,
                        crc32=actual_crc,
                    )
                    verified_count += 1
                    verified_bytes += payload_size
                    yield verified

                expected_index += 1
        finally:
            self._cursor = cursor
            report.blocks_seen = seen_count
            report.blocks_verified = verified_count
            report.bytes_verified = verified_bytes
            report.elapsed_ns = time.perf_counter_ns() - started

    def consume(
        self,
        handler: BlockHandler,
        *,
        continue_on_payload_error: bool = False,
    ) -> ReadReport:
        """Invoke ``handler`` only for fully verified blocks."""

        blocks = self.iter_verified_blocks(
            continue_on_payload_error=continue_on_payload_error
        )
        for block in blocks:
            handler(block)
        return self.report


def iter_verified_blocks(
    source: Union[str, Path, BinaryIO],
    *,
    max_block_size: int = MAX_BLOCK_SIZE,
) -> Iterator[VerifiedBlock]:
    reader = BinaryBlockReader(source, max_block_size=max_block_size)
    try:
        yield from reader.iter_verified_blocks()
    finally:
        reader.close()


def read_consume(
    source: Union[str, Path, BinaryIO],
    handler: BlockHandler,
    *,
    continue_on_payload_error: bool = False,
    max_block_size: int = MAX_BLOCK_SIZE,
) -> ReadReport:
    reader = BinaryBlockReader(source, max_block_size=max_block_size)
    try:
        return reader.consume(
            handler,
            continue_on_payload_error=continue_on_payload_error,
        )
    finally:
        reader.close()
