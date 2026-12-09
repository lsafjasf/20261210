"""Block-structured SST (sorted string table) with partial-fault isolation.

File layout:
    [block 0][block 1]...[block N-1][footer][footer_len:4][magic:4]

Block layout:
    header:  magic(4s) payload_len(I) payload_crc(I) record_count(I) header_crc(I)
    payload: records of  klen(I) key  vlen(I) value

The footer holds a per-block index (offset, size, first/last key) so a
reader can verify each block independently.  In ``isolation`` mode a
single unreadable/corrupt block is skipped, its affected key range is
reported explicitly, and all healthy blocks keep serving.  Only records
from blocks whose header and payload checksums verified are returned.
"""

from __future__ import annotations

import os
import struct
import zlib
from dataclasses import dataclass, field
from typing import BinaryIO, Iterator, List, Optional, Tuple

BLOCK_MAGIC = b"SSTB"
FILE_MAGIC = b"SSTF"
HEADER_STRUCT = struct.Struct("<4sIIII")  # magic, payload_len, payload_crc, record_count, header_crc
HEADER_SIZE = HEADER_STRUCT.size
TRAILER_STRUCT = struct.Struct("<I4s")  # footer_len, magic
DEFAULT_BLOCK_SIZE = 64 * 1024

REASON_BAD_MAGIC = "bad_block_magic"
REASON_HEADER_CHECKSUM = "header_checksum_mismatch"
REASON_PAYLOAD_CHECKSUM = "payload_checksum_mismatch"
REASON_UNREADABLE = "unreadable"


class SSTError(Exception):
    """Raised for unrecoverable SST problems (bad footer, baseline-mode fault)."""


@dataclass
class BlockMeta:
    block_id: int
    offset: int
    size: int  # header + payload
    record_count: int
    first_key: bytes
    last_key: bytes


@dataclass
class BlockFault:
    block_id: int
    reason: str
    first_key: bytes
    last_key: bytes

    @property
    def affected_range(self) -> Tuple[bytes, bytes]:
        return (self.first_key, self.last_key)


@dataclass
class ScanStats:
    bytes_read: int = 0
    blocks_verified: int = 0
    blocks_served: int = 0
    records_served: int = 0


@dataclass
class ScanResult:
    records: List[Tuple[bytes, bytes]] = field(default_factory=list)
    faults: List[BlockFault] = field(default_factory=list)
    stats: ScanStats = field(default_factory=ScanStats)


def _pack_record(key: bytes, value: bytes) -> bytes:
    return struct.pack("<I", len(key)) + key + struct.pack("<I", len(value)) + value


class SSTWriter:
    """Builds an SST file from sorted (key, value) pairs."""

    def __init__(self, path: str, block_size: int = DEFAULT_BLOCK_SIZE):
        self.path = path
        self.block_size = block_size

    def write(self, items: Iterator[Tuple[bytes, bytes]]) -> List[BlockMeta]:
        index: List[BlockMeta] = []
        with open(self.path, "wb") as fh:
            offset = 0
            payload = bytearray()
            first_key: Optional[bytes] = None
            last_key: Optional[bytes] = None
            count = 0

            def flush() -> None:
                nonlocal offset, payload, first_key, last_key, count
                if count == 0:
                    return
                payload_crc = zlib.crc32(bytes(payload))
                header = HEADER_STRUCT.pack(
                    BLOCK_MAGIC, len(payload), payload_crc, count, 0
                )
                header_crc = zlib.crc32(header[4:16])
                header = HEADER_STRUCT.pack(
                    BLOCK_MAGIC, len(payload), payload_crc, count, header_crc
                )
                fh.write(header)
                fh.write(payload)
                index.append(
                    BlockMeta(
                        block_id=len(index),
                        offset=offset,
                        size=HEADER_SIZE + len(payload),
                        record_count=count,
                        first_key=first_key,
                        last_key=last_key,
                    )
                )
                offset += HEADER_SIZE + len(payload)
                payload = bytearray()
                first_key = None
                last_key = None
                count = 0

            for key, value in items:
                if first_key is None:
                    first_key = key
                last_key = key
                payload += _pack_record(key, value)
                count += 1
                if len(payload) >= self.block_size:
                    flush()
            flush()

            footer = bytearray()
            footer += struct.pack("<I", len(index))
            for meta in index:
                footer += struct.pack("<QI", meta.offset, meta.size)
                footer += struct.pack("<H", len(meta.first_key)) + meta.first_key
                footer += struct.pack("<H", len(meta.last_key)) + meta.last_key
            footer += struct.pack("<I", zlib.crc32(bytes(footer)))
            fh.write(footer)
            fh.write(TRAILER_STRUCT.pack(len(footer), FILE_MAGIC))
        return index


def _parse_records(payload: memoryview, expected_count: int) -> List[Tuple[bytes, bytes]]:
    records: List[Tuple[bytes, bytes]] = []
    unpack = struct.unpack_from
    pos = 0
    end = len(payload)
    for _ in range(expected_count):
        (klen,) = unpack("<I", payload, pos)
        pos += 4
        key = bytes(payload[pos:pos + klen])
        pos += klen
        (vlen,) = unpack("<I", payload, pos)
        pos += 4
        value = bytes(payload[pos:pos + vlen])
        pos += vlen
        records.append((key, value))
    if pos != end:
        raise SSTError("payload length mismatch after parsing records")
    return records


def _verify_block(buf: bytes) -> str:
    """Return a fault reason, or "" when the block verifies cleanly."""
    if len(buf) < HEADER_SIZE:
        return REASON_UNREADABLE
    magic, payload_len, payload_crc, _count, header_crc = HEADER_STRUCT.unpack_from(buf, 0)
    if magic != BLOCK_MAGIC:
        return REASON_BAD_MAGIC
    if zlib.crc32(buf[4:16]) != header_crc:
        return REASON_HEADER_CHECKSUM
    if len(buf) != HEADER_SIZE + payload_len:
        return REASON_UNREADABLE
    if zlib.crc32(memoryview(buf)[HEADER_SIZE:]) != payload_crc:
        return REASON_PAYLOAD_CHECKSUM
    return ""


class SSTReader:
    """Reads an SST file in baseline (fail-fast) or isolation mode."""

    def __init__(self, path: str, fileobj: Optional[BinaryIO] = None):
        self.path = path
        self._fileobj = fileobj
        self.index: List[BlockMeta] = []
        self._load_index()

    def _open(self) -> BinaryIO:
        if self._fileobj is not None:
            return self._fileobj
        return open(self.path, "rb")

    def _load_index(self) -> None:
        with self._open() as fh:
            fh.seek(0, os.SEEK_END)
            size = fh.tell()
            if size < TRAILER_STRUCT.size:
                raise SSTError("file too small to be an SST")
            fh.seek(size - TRAILER_STRUCT.size)
            footer_len, magic = TRAILER_STRUCT.unpack(fh.read(TRAILER_STRUCT.size))
            if magic != FILE_MAGIC:
                raise SSTError("bad file trailer magic")
            if footer_len > size - TRAILER_STRUCT.size:
                raise SSTError("footer length out of bounds")
            fh.seek(size - TRAILER_STRUCT.size - footer_len)
            footer = fh.read(footer_len)
        if len(footer) != footer_len:
            raise SSTError("truncated footer")
        stored_crc = struct.unpack_from("<I", footer, footer_len - 4)[0]
        if zlib.crc32(footer[: footer_len - 4]) != stored_crc:
            raise SSTError("footer checksum mismatch")
        (count,) = struct.unpack_from("<I", footer, 0)
        pos = 4
        index: List[BlockMeta] = []
        for block_id in range(count):
            offset, bsize = struct.unpack_from("<QI", footer, pos)
            pos += 12
            (klen,) = struct.unpack_from("<H", footer, pos)
            pos += 2
            first_key = footer[pos:pos + klen]
            pos += klen
            (klen,) = struct.unpack_from("<H", footer, pos)
            pos += 2
            last_key = footer[pos:pos + klen]
            pos += klen
            index.append(BlockMeta(block_id, offset, bsize, -1, first_key, last_key))
        if pos + 4 != footer_len:
            raise SSTError("footer parse did not consume exact length")
        self.index = index

    def iter_scan(self, mode: str = "isolation") -> Iterator[Tuple[str, object]]:
        """Yield ("block", (meta, records)) and ("fault", BlockFault) events.

        ``mode="baseline"`` performs no verification and raises SSTError on
        malformed data.  ``mode="isolation"`` verifies every block, skips
        faulty ones, and reports their affected key ranges explicitly.
        """
        if mode not in ("baseline", "isolation"):
            raise ValueError("mode must be 'baseline' or 'isolation'")
        verify = mode == "isolation"
        with self._open() as fh:
            for meta in self.index:
                try:
                    fh.seek(meta.offset)
                    buf = fh.read(meta.size)
                except OSError:
                    buf = b""
                    read_error = True
                else:
                    read_error = len(buf) != meta.size
                if read_error:
                    if not verify:
                        raise SSTError(f"block {meta.block_id} unreadable")
                    yield ("fault", BlockFault(meta.block_id, REASON_UNREADABLE,
                                               meta.first_key, meta.last_key))
                    continue
                if verify:
                    reason = _verify_block(buf)
                    if reason:
                        yield ("fault", BlockFault(meta.block_id, reason,
                                                   meta.first_key, meta.last_key))
                        continue
                try:
                    _magic, _plen, _pcrc, count, _hcrc = HEADER_STRUCT.unpack_from(buf, 0)
                    records = _parse_records(memoryview(buf)[HEADER_SIZE:], count)
                except (SSTError, struct.error, IndexError, ValueError) as exc:
                    if not verify:
                        raise SSTError(f"block {meta.block_id} malformed: {exc}")
                    yield ("fault", BlockFault(meta.block_id, REASON_PAYLOAD_CHECKSUM,
                                               meta.first_key, meta.last_key))
                    continue
                meta.record_count = count
                yield ("block", (meta, records, len(buf)))

    def scan(self, mode: str = "isolation") -> ScanResult:
        result = ScanResult()
        for kind, payload in self.iter_scan(mode):
            if kind == "fault":
                result.faults.append(payload)  # type: ignore[arg-type]
            else:
                meta, records, nbytes = payload  # type: ignore[misc]
                result.records.extend(records)
                result.stats.blocks_served += 1
                result.stats.records_served += len(records)
                result.stats.bytes_read += nbytes
                if mode == "isolation":
                    result.stats.blocks_verified += 1
        return result
