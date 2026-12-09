import unittest

from cache_migration import CacheCluster, LruCache


class LruCacheTest(unittest.TestCase):
    def test_eviction_follows_lru_order(self) -> None:
        cache = LruCache(2)
        cache.put("a")
        cache.put("b")
        self.assertTrue(cache.get("a"))
        cache.put("c")
        self.assertFalse(cache.get("b"))
        self.assertTrue(cache.get("a"))
        self.assertTrue(cache.get("c"))

    def test_put_existing_key_refreshes_without_growth(self) -> None:
        cache = LruCache(2)
        cache.put("a")
        cache.put("b")
        cache.put("a")
        self.assertEqual(cache.used, 2)

    def test_resize_shrinks_by_eviction(self) -> None:
        cache = LruCache(4)
        for key in ("a", "b", "c", "d"):
            cache.put(key)
        cache.resize(2)
        self.assertEqual(cache.capacity, 2)
        self.assertEqual(cache.used, 2)
        self.assertFalse(cache.get("a"))
        self.assertTrue(cache.get("d"))


class CacheClusterTest(unittest.TestCase):
    def test_routing_is_deterministic_and_stats_are_tracked(self) -> None:
        cluster = CacheCluster("c", capacity=64, shard_count=8)
        key = "stable-key"
        shard_a = cluster._shard(key)
        shard_b = cluster._shard(key)
        self.assertIs(shard_a, shard_b)
        self.assertFalse(cluster.get(key))
        cluster.put(key)
        self.assertTrue(cluster.get(key))
        self.assertEqual(cluster.hits, 1)
        self.assertEqual(cluster.misses, 1)

    def test_resize_preserves_total_capacity(self) -> None:
        cluster = CacheCluster("c", capacity=100, shard_count=8)
        cluster.resize(125)
        self.assertEqual(cluster.capacity, 125)


if __name__ == "__main__":
    unittest.main()
