"""Append-only archive writer.

Frames are appended sequentially; the optional tail index is emitted only by
:meth:`ArchiveWriter.finalize`.  Tests (and real torn writes) can close the
file without finalizing, or truncate it, to exercise local-navigation
recovery against an incomplete tail index.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import BinaryIO, Union

from .format import (
    HEADER_SIZE,
    TAIL_FOOTER_SIZE,
    TAIL_RECORD_SIZE,
    crc32_bytes,
    encode_entry_header,
    encode_tail_footer,
    encode_tail_record,
)


@dataclass(frozen=True)
class WrittenFrame:
    offset: int
    total_frame_size: int
    sequence: int
    payload_crc32: int
    name: str


class ArchiveWriter:
    """Writes an archnav archive to a path or writable binary file object."""

    def __init__(self, target: Union[str, BinaryIO]):
        if isinstance(target, (str, os.PathLike)):
            self._file = open(target, "wb")
            self._owns_file = True
        else:
            self._file = target
            self._owns_file = False
        self._sequence = 0
        self._frames: list[WrittenFrame] = []
        self._closed = False
        self._finalized = False

    def __enter__(self) -> "ArchiveWriter":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        if exc_type is None:
            self.close()
        elif self._owns_file:
            self._file.close()

    @property
    def offset(self) -> int:
        return self._file.tell()

    @property
    def frame_count(self) -> int:
        return len(self._frames)

    def append(self, name: str, data: bytes) -> WrittenFrame:
        """Append one named entry and return its frame descriptor."""

        if self._closed:
            raise RuntimeError("writer is closed")
        name_bytes = name.encode("utf-8")
        frame_offset = self._file.tell()
        payload_crc = crc32_bytes(name_bytes)
        payload_crc = crc32_bytes(data, payload_crc)
        header = encode_entry_header(
            name_len=len(name_bytes),
            data_len=len(data),
            frame_offset=frame_offset,
            payload_crc=payload_crc,
            sequence=self._sequence,
        )
        self._file.write(header)
        self._file.write(name_bytes)
        self._file.write(data)
        frame = WrittenFrame(
            offset=frame_offset,
            total_frame_size=HEADER_SIZE + len(name_bytes) + len(data),
            sequence=self._sequence,
            payload_crc32=payload_crc,
            name=name,
        )
        self._frames.append(frame)
        self._sequence += 1
        return frame

    def finalize(self) -> int:
        """Write the tail index region plus footer; return the file size."""

        if self._finalized:
            raise RuntimeError("archive already finalized")
        index_offset = self._file.tell()
        index_crc = 0
        for frame in self._frames:
            record = encode_tail_record(
                frame.offset,
                frame.total_frame_size,
                frame.sequence,
                frame.payload_crc32,
            )
            index_crc = crc32_bytes(record, index_crc)
            self._file.write(record)
        index_size = len(self._frames) * TAIL_RECORD_SIZE
        self._file.write(
            encode_tail_footer(index_offset, index_size, len(self._frames), index_crc)
        )
        self._file.flush()
        os.fsync(self._file.fileno())
        self._finalized = True
        return self._file.tell()

    def close(self) -> None:
        """Flush and close.  Without :meth:`finalize` no tail index is written."""

        if self._closed:
            return
        self._file.flush()
        if self._owns_file:
            self._file.close()
        self._closed = True

    @property
    def finalized(self) -> bool:
        return self._finalized

    @property
    def tail_footer_size(self) -> int:
        return TAIL_FOOTER_SIZE
