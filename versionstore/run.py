"""Immutable on-disk layer backed by a sorted run file.

File layout::

    data blocks | sparse index | bloom filter | fixed footer

Data blocks contain entries sorted by ``(key, seqno)``. The sparse index only
records the first key and file offset of every block, so a point lookup
decodes a single block rather than the whole run, keeping per-read allocations
bounded to roughly one block (~8 KiB by default).
"""

from __future__ import annotations

import mmap
import os
from bisect import bisect_right

from .bloom import BloomFilter
from .encoding import (
    decode_bytes,
    decode_entry,
    decode_u32,
    decode_u64,
    encode_bytes,
    encode_entry,
    encode_u32,
    encode_u64,
)

MAGIC = b"VSRT"
FOOTER_SIZE = 52
DEFAULT_BLOCK_SIZE = 8 * 1024


class Run:
    def __init__(self, path: str, run_id: int, min_seqno: int, max_seqno: int,
                 entry_count: int, index: list[tuple[int, bytes]], bloom: BloomFilter):
        self.path = path
        self.run_id = run_id
        self.min_seqno = min_seqno
        self.max_seqno = max_seqno
        self.entry_count = entry_count
        self._index = index
        self._first_keys = [item[1] for item in index]
        self._bloom = bloom
        self._fh = open(path, "rb")
        self._mm = mmap.mmap(self._fh.fileno(), 0, access=mmap.ACCESS_READ)

    @property
    def bloom_bytes(self) -> int:
        return len(self._bloom.bits)

    def get(self, key: bytes, seqno: int) -> tuple[int, bytes | None] | None:
        if seqno < self.min_seqno or not self._bloom.might_contain(key):
            return None
        block_pos = bisect_right(self._first_keys, key) - 1
        if block_pos < 0:
            return None
        block_start = self._index[block_pos][0]
        next_offset = self._index[block_pos + 1][0] if block_pos + 1 < len(self._index) else self._data_end
        block = self._mm[block_start:next_offset]
        match: tuple[int, bytes | None] | None = None
        offset = 0
        while offset < len(block):
            entry_key, entry_seqno, value, offset = decode_entry(block, offset)
            if entry_key > key:
                break
            if entry_key == key and entry_seqno <= seqno:
                match = (entry_seqno, value)
        return match

    def iter_all(self):
        """Yield every version stored in the run, in sorted order."""
        for block_start, block_end in self._block_ranges():
            block = self._mm[block_start:block_end]
            offset = 0
            while offset < len(block):
                key, entry_seqno, value, offset = decode_entry(block, offset)
                yield key, entry_seqno, value

    def scan(self, start: bytes | None = None, end: bytes | None = None, seqno: int | None = None):
        visible = self.max_seqno if seqno is None else seqno
        if visible < self.min_seqno:
            return
        last_key: bytes | None = None
        last_hit: tuple[int, bytes | None] | None = None
        for key, entry_seqno, value in self.iter_all():
            if end is not None and key >= end:
                break
            if start is not None and key < start:
                continue
            if key != last_key:
                if last_hit is not None:
                    yield last_key, last_hit[0], last_hit[1]
                last_key = key
                last_hit = None
            if entry_seqno <= visible:
                last_hit = (entry_seqno, value)
        if last_hit is not None:
            yield last_key, last_hit[0], last_hit[1]

    def _block_ranges(self):
        for pos, (offset, _key) in enumerate(self._index):
            end = self._index[pos + 1][0] if pos + 1 < len(self._index) else self._data_end
            yield offset, end

    def close(self) -> None:
        self._mm.close()
        self._fh.close()

    def remove(self) -> None:
        self.close()
        try:
            os.remove(self.path)
        except FileNotFoundError:
            pass

    @classmethod
    def open(cls, path: str, run_id: int) -> "Run":
        with open(path, "rb") as handle:
            size = handle.seek(0, os.SEEK_END)
            handle.seek(size - FOOTER_SIZE)
            footer = handle.read(FOOTER_SIZE)
        if footer[:4] != MAGIC:
            raise ValueError(f"bad run magic in {path}")
        index_offset, index_len = decode_u64(footer, 4)[0], decode_u32(footer, 12)[0]
        bloom_offset, bloom_len = decode_u64(footer, 16)[0], decode_u32(footer, 24)[0]
        min_seqno, max_seqno = decode_u64(footer, 28)[0], decode_u64(footer, 36)[0]
        entry_count = decode_u64(footer, 44)[0]
        with open(path, "rb") as handle:
            handle.seek(index_offset)
            index_blob = handle.read(index_len)
            handle.seek(bloom_offset)
            bloom_blob = handle.read(bloom_len)
        count = decode_u32(index_blob, 0)[0]
        pos = 4
        index: list[tuple[int, bytes]] = []
        for _ in range(count):
            block_offset = decode_u64(index_blob, pos)[0]
            pos += 8
            first_key, pos = decode_bytes(index_blob, pos)
            index.append((block_offset, first_key))
        bloom, _ = BloomFilter.from_bytes(bloom_blob)
        run = cls(path, run_id, min_seqno, max_seqno, entry_count, index, bloom)
        run._data_end = index_offset
        return run


class RunBuilder:
    def __init__(self, path: str, run_id: int, block_size: int = DEFAULT_BLOCK_SIZE) -> None:
        self.path = path
        self.run_id = run_id
        self.block_size = block_size
        self._fh = open(path, "wb")
        self._index: list[tuple[int, bytes]] = []
        self._block = bytearray()
        self._block_start = 0
        self._keys: set[bytes] = set()
        self.entry_count = 0
        self.min_seqno: int | None = None
        self.max_seqno = 0

    def add(self, key: bytes, seqno: int, value: bytes | None) -> None:
        if not self._index and not self._block:
            self._block_start = 0
        if not self._block:
            self._block_start = self._fh.tell()
            self._index.append((self._block_start, key))
        self._block.extend(encode_entry(key, seqno, value))
        self._keys.add(key)
        self.entry_count += 1
        if self.min_seqno is None or seqno < self.min_seqno:
            self.min_seqno = seqno
        if seqno > self.max_seqno:
            self.max_seqno = seqno
        if len(self._block) >= self.block_size:
            self._flush_block()

    def _flush_block(self) -> None:
        self._fh.write(self._block)
        self._block.clear()

    def finish(self) -> Run:
        if self._block or not self._index:
            if not self._index:
                self._index.append((0, b""))
            self._flush_block()
        data_end = self._fh.tell()
        index_blob = encode_u32(len(self._index))
        for offset, first_key in self._index:
            index_blob += encode_u64(offset) + encode_bytes(first_key)
        index_offset = data_end
        self._fh.write(index_blob)
        bloom = BloomFilter.build(self._keys)
        bloom_blob = bloom.to_bytes()
        bloom_offset = self._fh.tell()
        self._fh.write(bloom_blob)
        footer = (
            MAGIC
            + encode_u64(index_offset)
            + encode_u32(len(index_blob))
            + encode_u64(bloom_offset)
            + encode_u32(len(bloom_blob))
            + encode_u64(self.min_seqno if self.min_seqno is not None else 0)
            + encode_u64(self.max_seqno)
            + encode_u64(self.entry_count)
        )
        assert len(footer) == FOOTER_SIZE
        self._fh.write(footer)
        self._fh.flush()
        os.fsync(self._fh.fileno())
        self._fh.close()
        run = Run.open(self.path, self.run_id)
        return run
