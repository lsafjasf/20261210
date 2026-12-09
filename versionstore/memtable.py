"""Mutable in-memory layer (L0).

Writes append monotonically increasing sequence numbers. Per-key versions are
kept in insertion order (oldest first) and located with binary search, so
snapshot reads never observe versions newer than their sequence number.
"""

from __future__ import annotations

from bisect import bisect_left


class Memtable:
    def __init__(self) -> None:
        self._versions: dict[bytes, list[tuple[int, bytes | None]]] = {}
        self._sorted_keys: list[bytes] | None = None
        self.entry_count = 0
        self.bytes_size = 0

    def add(self, key: bytes, seqno: int, value: bytes | None) -> None:
        self._versions.setdefault(key, []).append((seqno, value))
        self._sorted_keys = None
        self.entry_count += 1
        self.bytes_size += len(key) + (0 if value is None else len(value)) + 9

    def _visible_index(self, versions: list[tuple[int, bytes | None]], seqno: int) -> int:
        """Return the index of the newest version with sequence <= ``seqno``."""
        lo, hi = 0, len(versions)
        while lo < hi:
            mid = (lo + hi) >> 1
            if versions[mid][0] <= seqno:
                lo = mid + 1
            else:
                hi = mid
        return lo - 1

    def get(self, key: bytes, seqno: int) -> tuple[int, bytes | None] | None:
        versions = self._versions.get(key)
        if not versions:
            return None
        index = self._visible_index(versions, seqno)
        if index < 0:
            return None
        version_seqno, value = versions[index]
        return version_seqno, value

    def keys_sorted(self) -> list[bytes]:
        if self._sorted_keys is None:
            self._sorted_keys = sorted(self._versions)
        return self._sorted_keys

    def scan(self, start: bytes | None, end: bytes | None, seqno: int):
        keys = self.keys_sorted()
        lo = 0 if start is None else bisect_left(keys, start)
        for key in keys[lo:]:
            if end is not None and key >= end:
                break
            hit = self.get(key, seqno)
            if hit is not None:
                yield key, hit[0], hit[1]

    def iter_all(self):
        """Yield every stored version in (key, seqno, value) sorted order."""
        for key in self.keys_sorted():
            for version_seqno, value in self._versions[key]:
                yield key, version_seqno, value

    def __len__(self) -> int:
        return self.entry_count
