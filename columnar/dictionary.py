"""Shared immutable dictionaries and their cross-column cache."""

from __future__ import annotations

from dataclasses import dataclass
from typing import List, Sequence, Tuple

from .enums import DType


class Dictionary:
    """An immutable, shareable value dictionary.

    One dictionary may be referenced by many column blocks (different columns
    and/or row groups). Values are stored once; blocks only keep integer index
    arrays, which is what keeps the memory ceiling low.
    """

    __slots__ = ("dict_id", "dtype", "_values", "_tuple")

    def __init__(self, dict_id: str, dtype: DType, values: Sequence):
        self.dict_id = dict_id
        self.dtype = dtype
        self._values: List = list(values)
        self._tuple: Tuple = tuple(self._values)

    @property
    def size(self) -> int:
        return len(self._values)

    @property
    def values(self) -> Tuple:
        return self._tuple

    def value_at(self, index: int):
        return self._values[index]

    def __len__(self) -> int:
        return len(self._values)

    def __repr__(self) -> str:
        return f"Dictionary(id={self.dict_id!r}, dtype={self.dtype.value}, size={self.size})"


@dataclass
class CacheStats:
    hits: int = 0
    misses: int = 0

    @property
    def lookups(self) -> int:
        return self.hits + self.misses

    @property
    def hit_rate(self) -> float:
        total = self.lookups
        return 1.0 if total == 0 else self.hits / total


class DictionaryCache:
    """Process-wide cache keyed by dictionary id.

    Dictionary payloads are already held by the registry; the cache models the
    hot-value lookup structure used while decoding and is shared by every block
    referencing the same dictionary, so column isolation never fragments it.
    """

    def __init__(self, capacity: int = 256):
        self.capacity = capacity
        self._entries: dict[str, Tuple] = {}
        self._lru: List[str] = []
        self.stats = CacheStats()

    def get(self, dictionary: Dictionary) -> Tuple:
        key = dictionary.dict_id
        cached = self._entries.get(key)
        if cached is not None:
            self.stats.hits += 1
            self._touch(key)
            return cached
        self.stats.misses += 1
        values = dictionary.values
        self._put(key, values)
        return values

    def _touch(self, key: str) -> None:
        if key in self._lru:
            self._lru.remove(key)
        self._lru.append(key)

    def _put(self, key: str, values: Tuple) -> None:
        if key in self._entries:
            self._touch(key)
            return
        self._entries[key] = values
        self._lru.append(key)
        if len(self._lru) > self.capacity:
            evict = self._lru.pop(0)
            self._entries.pop(evict, None)

    def reset_stats(self) -> None:
        self.stats = CacheStats()
