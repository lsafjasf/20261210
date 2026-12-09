"""Memory-mapped block scanner with the same integrity gate."""

from __future__ import annotations

import mmap
import os
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Optional, Union

from .errors import (
    BlockGateError,
    BlockSizeError,
    FileHeaderError,
    FooterError,
    FrameError,
    IntegrityError,
    SequenceError,
    TrailingDataError,
    TruncatedError,
)
from .format import (
    BLOCK_HEADER,
    BLOCK_HEADER_CRC,
    BLOCK_HEADER_SIZE,
    BLOCK_MAGIC,
    FILE_FOOTER,
    FILE_FOOTER_CRC,
    FILE_FOOTER_SIZE,
    FILE_HEADER,
    FILE_HEADER_CRC,
    FILE_HEADER_SIZE,
    FILE_MAGIC,
    FOOTER_MAGIC,
    FORMAT_VERSION,
    MAX_BLOCK_SIZE,
    crc32,
)
from .reader import VerifiedBlock


@dataclass(slots=True)
class ScanReport:
    blocks_verified: int = 0
    bytes_verified: int = 0
    blocks_seen: int = 0
    errors: list[BlockGateError] = field(default_factory=list)
    complete: bool = False
    elapsed_ns: int = 0
    bytes_scanned: int = 0


BlockHandler = Callable[[VerifiedBlock], object]


def _frame_error(
    message: str,
    *,
    offset: int,
    block_index: Optional[int] = None,
    payload_offset: Optional[int] = None,
) -> FrameError:
    return FrameError(
        message,
        offset=offset,
        block_index=block_index,
        payload_offset=payload_offset,
    )


def _validate_file_header(data: mmap.mmap) -> None:
    if len(data) < FILE_HEADER_SIZE + FILE_FOOTER_SIZE:
        raise TruncatedError(
            "file is smaller than the fixed headers",
            offset=0,
        )
    body = data[: FILE_HEADER.size]
    stored = FILE_HEADER_CRC.unpack(data[FILE_HEADER.size : FILE_HEADER_SIZE])[0]
    if crc32(body) != stored:
        raise FileHeaderError("file header checksum mismatch", offset=0)
    magic, version, _flags, header_size = FILE_HEADER.unpack(body)
    if magic != FILE_MAGIC:
        raise FileHeaderError("bad file magic", offset=0)
    if version != FORMAT_VERSION:
        raise FileHeaderError(
            f"unsupported format version {version}",
            offset=0,
        )
    if header_size != FILE_HEADER_SIZE:
        raise FileHeaderError(
            f"bad file header size {header_size}",
            offset=0,
        )


class BinaryBlockScanner:
    """Scan a block file without releasing unverified payloads."""

    def __init__(
        self,
        path: Union[str, Path],
        *,
        max_block_size: int = MAX_BLOCK_SIZE,
    ) -> None:
        if max_block_size <= 0:
            raise ValueError("max_block_size must be positive")
        self.path = os.fspath(path)
        self.max_block_size = max_block_size
        self.errors: list[BlockGateError] = []
        self._started = False
        self._report = ScanReport()

    @property
    def report(self) -> ScanReport:
        return self._report

    def _scan(
        self, handler: Optional[BlockHandler], continue_on_error: bool
    ) -> ScanReport:
        if self._started:
            raise RuntimeError("scanner can only be consumed once")
        self._started = True
        started = time.perf_counter_ns()
        report = ScanReport()
        self._report = report

        try:
            with open(self.path, "rb") as source:
                size = os.fstat(source.fileno()).st_size
                if size == 0:
                    raise TruncatedError("empty block file", offset=0)
                with mmap.mmap(source.fileno(), 0, access=mmap.ACCESS_READ) as data:
                    report.bytes_scanned = size
                    _validate_file_header(data)
                    cursor = FILE_HEADER_SIZE
                    expected_index = 0
                    total_payload = 0
                    complete_footer = False

                    while cursor < size:
                        if cursor + 4 > size:
                            raise TruncatedError(
                                "truncated record magic",
                                offset=cursor,
                                block_index=expected_index,
                            )
                        magic = data[cursor : cursor + 4]
                        if magic == FOOTER_MAGIC:
                            complete_footer = True
                            self._finish_footer(
                                data,
                                cursor,
                                report.blocks_seen,
                                total_payload,
                            )
                            break
                        if magic != BLOCK_MAGIC:
                            raise _frame_error(
                                "unknown record magic",
                                offset=cursor,
                                block_index=expected_index,
                            )
                        cursor, total_payload = self._scan_block(
                            data,
                            cursor,
                            expected_index,
                            report,
                            total_payload,
                            handler,
                            continue_on_error,
                        )
                        expected_index += 1

                    if not complete_footer:
                        raise TruncatedError(
                            "missing footer",
                            offset=cursor,
                            block_index=expected_index,
                        )
                    report.complete = True
        finally:
            report.elapsed_ns = time.perf_counter_ns() - started
        return report

    def _scan_block(
        self,
        data: mmap.mmap,
        offset: int,
        expected_index: int,
        report: ScanReport,
        total_payload: int,
        handler: Optional[BlockHandler],
        continue_on_error: bool,
    ) -> tuple[int, int]:
        if offset + BLOCK_HEADER_SIZE > len(data):
            raise TruncatedError(
                "truncated block header",
                offset=offset,
                block_index=expected_index,
            )
        raw = data[offset : offset + BLOCK_HEADER_SIZE]
        body = raw[: BLOCK_HEADER.size]
        stored = BLOCK_HEADER_CRC.unpack(raw[BLOCK_HEADER.size :])[0]
        payload_offset = offset + BLOCK_HEADER_SIZE
        if crc32(body) != stored:
            raise _frame_error(
                "block header checksum mismatch",
                offset=offset,
                block_index=expected_index,
                payload_offset=payload_offset,
            )
        _, index, payload_size, payload_crc = BLOCK_HEADER.unpack(body)
        if index != expected_index:
            raise SequenceError(
                f"expected block index {expected_index}, got {index}",
                offset=offset,
                block_index=index,
                payload_offset=payload_offset,
            )
        if payload_size > self.max_block_size:
            raise BlockSizeError(
                f"payload size {payload_size} exceeds {self.max_block_size}",
                offset=offset,
                block_index=index,
                payload_offset=payload_offset,
            )
        payload_end = payload_offset + payload_size
        if payload_end > len(data):
            raise TruncatedError(
                "truncated block payload",
                offset=offset,
                block_index=index,
                payload_offset=payload_offset,
            )

        report.blocks_seen += 1
        new_total_payload = total_payload + payload_size
        payload = data[payload_offset:payload_end]
        actual_crc = crc32(payload)
        if actual_crc != payload_crc:
            error = IntegrityError(
                "block payload checksum mismatch",
                offset=offset,
                block_index=index,
                payload_offset=payload_offset,
                expected_crc=payload_crc,
                actual_crc=actual_crc,
            )
            report.errors.append(error)
            self.errors.append(error)
            if not continue_on_error:
                raise error
            return payload_end, new_total_payload

        verified = VerifiedBlock(
            index=index,
            offset=offset,
            payload_offset=payload_offset,
            payload=payload,
            crc32=actual_crc,
        )
        report.blocks_verified += 1
        report.bytes_verified += payload_size
        if handler is not None:
            handler(verified)
        return payload_end, new_total_payload

    @staticmethod
    def _finish_footer(
        data: mmap.mmap,
        offset: int,
        seen_count: int,
        total_payload: int,
    ) -> None:
        footer_end = offset + FILE_FOOTER_SIZE
        if footer_end > len(data):
            raise TruncatedError("truncated footer", offset=offset)
        raw = data[offset:footer_end]
        body = raw[: FILE_FOOTER.size]
        stored = FILE_FOOTER_CRC.unpack(raw[FILE_FOOTER.size :])[0]
        if crc32(body) != stored:
            raise FooterError("footer checksum mismatch", offset=offset)
        magic, block_count, payload_bytes = FILE_FOOTER.unpack(body)
        if magic != FOOTER_MAGIC:
            raise FooterError("bad footer magic", offset=offset)
        if block_count != seen_count:
            raise FooterError(
                f"footer count {block_count} != seen {seen_count}",
                offset=offset,
            )
        if payload_bytes != total_payload:
            raise FooterError(
                f"footer payload bytes {payload_bytes} != {total_payload}",
                offset=offset,
            )
        if footer_end != len(data):
            raise TrailingDataError(
                "trailing bytes after footer",
                offset=footer_end,
            )
    def consume(
        self,
        handler: BlockHandler,
        *,
        continue_on_error: bool = True,
    ) -> ScanReport:
        return self._scan(handler, continue_on_error)


def scan_consume(
    path: Union[str, Path],
    handler: BlockHandler,
    *,
    continue_on_error: bool = True,
    max_block_size: int = MAX_BLOCK_SIZE,
) -> ScanReport:
    scanner = BinaryBlockScanner(path, max_block_size=max_block_size)
    return scanner.consume(handler, continue_on_error=continue_on_error)
