"""Reference-region isolated differential encoding.

The stream is split into independent *reference windows*.  Every window owns
its own absolute base value, direction markers, framing length and checksums,
so damage stays inside one window: it can never be reinterpreted as a zero
delta, bleed into a neighbour, or shift the rest of the stream.

Per-window frame (little endian)::

    MAGIC   b"DISO"                      4 B
    index   unsigned 32-bit window id    4 B
    count   unsigned 16-bit value count  2 B  (number of deltas)
    base    signed   64-bit first value  8 B
    ref     signed   64-bit prior anchor 8 B  (base for the first window)
    hcrc    CRC32 of the 26 header bytes 4 B
    blen    unsigned 32-bit body length  4 B
    body    zig-zag varint deltas        count varints
    bcrc    CRC32 of the body            4 B

The first delta crosses the region boundary (``ref -> base``) and the reader
verifies it independently of both CRCs, giving every window its own
direction and boundary proof.  Damaged windows are skipped after resync and
emit no values at all, so a corruption can never be read as a zero delta.
"""

from __future__ import annotations

import struct
import zlib
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field

from .common import (
    BufferedReader,
    UnexpectedEOF,
    file_size,
    write_varint,
    zigzag_decode,
    zigzag_encode,
)
from .baseline import INT64_MAX, INT64_MIN, _check_value

MAGIC = b"DISO"
HEADER_FMT = "<4sIHqq"
HEADER_SIZE = 26
HCRC_SIZE = 4
BLEN_SIZE = 4
BCRC_SIZE = 4
FRAME_PREFIX = HEADER_SIZE + HCRC_SIZE + BLEN_SIZE
MAX_COUNT = 0xFFFF

# Error codes reported on a damaged window.
ERR_TRUNCATED = "truncated"
ERR_BAD_MAGIC = "bad_magic"
ERR_BAD_HEADER_CRC = "bad_header_crc"
ERR_BAD_BODY_CRC = "bad_body_crc"
ERR_BAD_BODY_LEN = "bad_body_length"
ERR_COUNT_OVERFLOW = "count_overflow"
ERR_BOUNDARY = "boundary_mismatch"
ERR_SEQUENCE = "sequence_gap"


@dataclass
class WindowResult:
    """Outcome of decoding one reference window."""

    index: int
    expected_index: int
    count: int
    values: list[int]
    ok: bool
    ref: int = 0
    error: str | None = None
    offset: int = 0
    next_offset: int = 0


@dataclass
class StreamStats:
    windows: int = 0
    values: int = 0
    corrupt_windows: int = 0
    resyncs: int = 0
    errors: list[WindowResult] = field(default_factory=list)


class IsolatedEncoder:
    """Encodes values into independently verifiable reference windows."""

    def __init__(self, window_size: int = 1024) -> None:
        if not 1 <= window_size <= MAX_COUNT:
            raise ValueError("window_size must be in [1, 65535]")
        self._window_size = window_size

    def encode_stream(self, values: Iterable[int], path: str) -> int:
        buffer: list[int] = []
        index = 0
        ref = 0
        with open(path, "wb") as handle:
            def flush() -> None:
                nonlocal buffer, index, ref
                if buffer:
                    window_ref = buffer[0] if index == 0 else ref
                    handle.write(
                        self._encode_window(index, buffer, window_ref)
                    )
                    ref = buffer[-1]
                    index += 1
                    buffer = []

            for value in values:
                _check_value(value)
                buffer.append(value)
                if len(buffer) == self._window_size:
                    flush()
            flush()
        return file_size(path)

    def _encode_window(self, index: int, values: list[int], ref: int) -> bytes:
        count = len(values)
        base = values[0]
        header = struct.pack(HEADER_FMT, MAGIC, index, count, base, ref)
        hcrc = struct.pack("<I", zlib.crc32(header))

        body = bytearray()
        previous = ref
        for value in values:
            body += write_varint(zigzag_encode(value - previous))
            previous = value
        body_bytes = bytes(body)
        blen = struct.pack("<I", len(body_bytes))
        bcrc = struct.pack("<I", zlib.crc32(body_bytes))
        return header + hcrc + blen + body_bytes + bcrc


class IsolatedReader:
    """Decodes reference windows with per-window isolation and recovery."""

    def __init__(self, path: str, chunk_size: int = 1 << 16) -> None:
        self._path = path
        self._chunk_size = chunk_size

    def _open(self) -> tuple[BufferedReader, int]:
        handle = open(self._path, "rb")
        return BufferedReader(handle, self._chunk_size), file_size(self._path)

    def iter_windows(self) -> Iterator[WindowResult]:
        reader, size = self._open()
        expected = 0
        previous: WindowResult | None = None
        try:
            while reader.pos < size:
                frame_end = -1
                try:
                    result, ref_value = self._read_window(
                        reader, size, expected
                    )
                    frame_end = result.next_offset
                except UnexpectedEOF:
                    yield WindowResult(
                        index=-1,
                        expected_index=expected,
                        count=0,
                        values=[],
                        ok=False,
                        error=ERR_TRUNCATED,
                        offset=reader.pos,
                        next_offset=size,
                    )
                    return

                if result.ok and result.index == expected:
                    if expected == 0 and result.ref != result.values[0]:
                        result.ok = False
                        result.error = ERR_BOUNDARY
                    if previous is not None and previous.ok:
                        if not self._check_boundary(
                            previous, result, ref_value
                        ):
                            result.ok = False
                            result.error = ERR_BOUNDARY
                    if result.ok:
                        yield result
                        previous = result
                        expected += 1
                        continue

                # Header was trustworthy, so blen tells us exactly where this
                # region ends: skip the whole damaged window in one jump.
                if result.error is None:
                    result.error = ERR_SEQUENCE
                yield result
                if frame_end > 0:
                    reader.hard_seek(frame_end)
                    expected += 1
                    previous = None
                    continue

                # Damage that breaks framing: locate the next valid header and
                # report every skipped window once, preserving numbering.
                found = self._resync(reader, size, expected)
                if found is None:
                    return
                index, offset = found
                expected += 1
                while expected < index:
                    yield WindowResult(
                        index=-1,
                        expected_index=expected,
                        count=0,
                        values=[],
                        ok=False,
                        error=ERR_BAD_MAGIC,
                        offset=offset,
                        next_offset=offset,
                    )
                    expected += 1
                previous = None
        finally:
            reader._file.close()

    @staticmethod
    def _check_boundary(
        previous: WindowResult, current: WindowResult, current_ref: int
    ) -> bool:
        """Independent direction/boundary guard between adjacent windows.

        ``current_ref`` is the anchor recorded in the current header.  The
        first encoded delta must move from that anchor to the current base.
        When both windows are intact this anchor equals the previous tail,
        proving the boundary and the sign of the crossing delta without
        relying on either checksum.
        """
        if not previous.values or not current.values:
            return False
        return current_ref == previous.values[-1]

    def iter_values(self) -> Iterator[int]:
        """Yield values from verified windows only; damaged windows emit none.

        A damaged window therefore cannot produce a zero delta or any other
        fabricated value: its region is simply skipped after resync.
        """
        for window in self.iter_windows():
            if window.ok:
                yield from window.values

    def verify_all(self) -> StreamStats:
        stats = StreamStats()
        for window in self.iter_windows():
            stats.windows += 1
            if window.ok:
                stats.values += len(window.values)
            else:
                stats.corrupt_windows += 1
                stats.errors.append(window)
                if window.error == ERR_BAD_MAGIC:
                    stats.resyncs += 1
        return stats

    def _read_window(
        self, reader: BufferedReader, size: int, expected: int
    ) -> tuple[WindowResult, int]:
        offset = reader.pos
        prefix = reader.read(FRAME_PREFIX)
        if len(prefix) < FRAME_PREFIX:
            raise UnexpectedEOF("short window prefix")
        raw_header = prefix[:HEADER_SIZE]
        stored_hcrc = struct.unpack(
            "<I", prefix[HEADER_SIZE:HEADER_SIZE + HCRC_SIZE]
        )[0]
        body_len = struct.unpack(
            "<I", prefix[HEADER_SIZE + HCRC_SIZE:FRAME_PREFIX]
        )[0]

        magic, index, count, base, ref = struct.unpack(HEADER_FMT, raw_header)
        generic = WindowResult(
            index=index if magic == MAGIC else -1,
            expected_index=expected,
            count=0,
            values=[],
            ok=False,
            ref=ref,
            offset=offset,
        )
        if magic != MAGIC:
            generic.error = ERR_BAD_MAGIC
            reader.hard_seek(offset)
            return generic, ref
        if zlib.crc32(raw_header) != stored_hcrc:
            generic.error = ERR_BAD_HEADER_CRC
            reader.hard_seek(offset)
            return generic, ref
        if count > MAX_COUNT or body_len > MAX_COUNT * 10:
            generic.error = ERR_COUNT_OVERFLOW
            reader.hard_seek(offset)
            return generic, ref

        body_start = reader.pos
        body_limit = body_start + body_len
        frame_end = body_limit + BCRC_SIZE
        if frame_end > size:
            generic.error = ERR_TRUNCATED
            reader.hard_seek(offset)
            return generic, ref

        try:
            values, body_crc = self._decode_body(
                reader, body_limit, count, ref
            )
        except (ValueError, UnexpectedEOF):
            generic.error = ERR_BAD_BODY_LEN
            generic.next_offset = frame_end
            reader.hard_seek(frame_end)
            return generic, ref
        if values is None:
            generic.error = ERR_BAD_BODY_LEN
            reader.hard_seek(offset)
            generic.next_offset = frame_end
            return generic, ref
        bcrc_bytes = reader.read(BCRC_SIZE)
        if len(bcrc_bytes) != BCRC_SIZE:
            generic.error = ERR_TRUNCATED
            reader.hard_seek(offset)
            return generic, ref
        if body_crc != struct.unpack("<I", bcrc_bytes)[0]:
            generic.error = ERR_BAD_BODY_CRC
            reader.hard_seek(offset)
            generic.next_offset = frame_end
            return generic, ref
        if not values or values[0] != base:
            generic.error = ERR_BAD_BODY_LEN
            reader.hard_seek(offset)
            generic.next_offset = frame_end
            return generic, ref

        reader.seek(frame_end)
        return (
            WindowResult(
                index=index,
                expected_index=expected,
                count=count,
                values=values,
                ok=True,
                ref=ref,
                offset=offset,
                next_offset=frame_end,
            ),
            ref,
        )

    def _decode_body(
        self,
        reader: BufferedReader,
        body_limit: int,
        count: int,
        ref: int,
    ) -> tuple[list[int] | None, int]:
        """Decode varints up to ``body_limit`` while streaming the CRC.

        Returns (values, body_crc); values is None on any framing violation.
        """
        values: list[int] = []
        current = ref
        body_crc = 0
        for _ in range(count):
            encoded, raw_varint = self._read_varint(reader, body_limit)
            body_crc = zlib.crc32(raw_varint, body_crc)
            current += zigzag_decode(encoded)
            if not INT64_MIN <= current <= INT64_MAX:
                return None, body_crc
            values.append(current)
        if reader.pos != body_limit:
            return None, body_crc
        return values, body_crc

    @staticmethod
    def _read_varint(
        reader: BufferedReader, limit: int
    ) -> tuple[int, bytes]:
        """Decode one varint, returning its raw bytes for incremental CRC."""
        buffered_start = reader._end - len(reader._buf)
        buffered_end = reader._end
        if reader.pos >= buffered_end:
            reader._fill()
            buffered_start = reader._end - len(reader._buf)
            buffered_end = reader._end

        # Fast path: the whole varint sits inside the current buffer, so the
        # raw bytes are a zero-copy slice and no per-byte allocation happens.
        local = reader.pos - buffered_start
        safe_end = min(limit, buffered_end)
        chunk = reader._buf
        cursor = local
        shift = 0
        result = 0
        while cursor < len(chunk) and buffered_start + cursor < safe_end:
            byte = chunk[cursor]
            result |= (byte & 0x7F) << shift
            cursor += 1
            if not byte & 0x80:
                raw = bytes(chunk[local:cursor])
                reader._pos = buffered_start + cursor
                return result, raw
            shift += 7
            if shift > 70 or cursor - local > 10:
                raise ValueError("varint too long")

        # Slow path: varint straddles a buffer boundary; decode byte by byte
        # and keep an explicit copy of the raw bytes.
        shift = 0
        result = 0
        start = reader.pos
        raw = bytearray()
        while True:
            if reader.pos >= limit:
                raise ValueError("varint crossed window body boundary")
            byte = reader.read_byte()
            if byte < 0:
                raise UnexpectedEOF("truncated window body")
            raw.append(byte)
            result |= (byte & 0x7F) << shift
            if not byte & 0x80:
                return result, bytes(raw)
            shift += 7
            if shift > 70 or reader.pos - start > 10:
                raise ValueError("varint too long")

    def _resync(
        self, reader: BufferedReader, size: int, expected: int
    ) -> tuple[int, int] | None:
        position = reader.pos
        need = HEADER_SIZE + HCRC_SIZE
        step = max(self._chunk_size - need, 1 << 20)
        overlap = need - 1
        scan = position
        reader.hard_seek(scan)
        tail = b""
        while scan < size:
            chunk = reader._file.read(step)
            if not chunk:
                return None
            block = tail + chunk
            block_base = scan - len(tail)
            local = 0
            while True:
                hit = block.find(MAGIC, local)
                if hit < 0 or hit + need > len(block):
                    break
                raw = block[hit:hit + HEADER_SIZE]
                hcrc_bytes = block[hit + HEADER_SIZE:hit + need]
                magic, index, _count, _base, _ref = struct.unpack(
                    HEADER_FMT, raw
                )
                if (
                    index >= expected
                    and zlib.crc32(raw)
                    == struct.unpack("<I", hcrc_bytes)[0]
                ):
                    found_at = block_base + hit
                    reader.hard_seek(found_at)
                    return index, found_at
                local = hit + 1
            tail = block[-overlap:] if len(block) >= overlap else block
            scan += len(chunk)
        return None
