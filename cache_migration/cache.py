"""分片 LRU 缓存与缓存集群抽象。"""

from __future__ import annotations

import hashlib
from collections import OrderedDict


class LruCache:
    """单分片 LRU 缓存，容量以键数量计。"""

    def __init__(self, capacity: int) -> None:
        if capacity <= 0:
            raise ValueError("capacity must be positive")
        self._capacity = capacity
        self._store: OrderedDict[str, None] = OrderedDict()

    @property
    def capacity(self) -> int:
        return self._capacity

    @property
    def used(self) -> int:
        return len(self._store)

    def get(self, key: str) -> bool:
        if key in self._store:
            self._store.move_to_end(key)
            return True
        return False

    def put(self, key: str) -> None:
        if key in self._store:
            self._store.move_to_end(key)
            return
        self._store[key] = None
        while len(self._store) > self._capacity:
            self._store.popitem(last=False)

    def resize(self, capacity: int) -> None:
        if capacity <= 0:
            raise ValueError("capacity must be positive")
        self._capacity = capacity
        while len(self._store) > self._capacity:
            self._store.popitem(last=False)


class CacheCluster:
    """由多个 LRU 分片组成的缓存集群。"""

    def __init__(self, name: str, capacity: int, shard_count: int = 16) -> None:
        if shard_count <= 0:
            raise ValueError("shard_count must be positive")
        if capacity < shard_count:
            raise ValueError("capacity must be at least shard_count")
        self.name = name
        self.shard_count = shard_count
        base, extra = divmod(capacity, shard_count)
        self._shards = [
            LruCache(base + (1 if idx < extra else 0))
            for idx in range(shard_count)
        ]
        self.hits = 0
        self.misses = 0

    def _shard(self, key: str) -> LruCache:
        digest = hashlib.blake2b(key.encode("utf-8"), digest_size=8).digest()
        index = int.from_bytes(digest, "big") % self.shard_count
        return self._shards[index]

    @property
    def capacity(self) -> int:
        return sum(shard.capacity for shard in self._shards)

    @property
    def used(self) -> int:
        return sum(shard.used for shard in self._shards)

    def get(self, key: str) -> bool:
        hit = self._shard(key).get(key)
        if hit:
            self.hits += 1
        else:
            self.misses += 1
        return hit

    def put(self, key: str) -> None:
        self._shard(key).put(key)

    def resize(self, capacity: int) -> None:
        """调整总容量；缩容时按 LRU 淘汰。"""
        if capacity < self.shard_count:
            raise ValueError("capacity must be at least shard_count")
        base, extra = divmod(capacity, self.shard_count)
        for idx, shard in enumerate(self._shards):
            shard.resize(base + (1 if idx < extra else 0))

    def hit_rate(self) -> float:
        total = self.hits + self.misses
        return self.hits / total if total else 0.0
