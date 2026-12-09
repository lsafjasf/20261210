import unittest

from cache_migration import (
    CacheCluster,
    DualClusterRouter,
    LatencyModel,
    Origin,
    OriginBudget,
)
from cache_migration.router import (
    NEW_HIT,
    OLD_HIT,
    ORIGIN_FETCH,
    PEER_FALLBACK_HIT,
    ERROR,
)


def build_router() -> DualClusterRouter:
    old = CacheCluster("old", capacity=32)
    new = CacheCluster("new", capacity=32)
    origin = Origin()
    budget = OriginBudget(baseline_per_tick=100.0, window_ticks=2)
    return DualClusterRouter(
        old, new, origin, budget, LatencyModel(seed=3)
    )


class RouterWarmupTest(unittest.TestCase):
    def test_warm_subset_is_stable(self) -> None:
        router = build_router()
        router.set_warm_fraction(0.5)
        first = {router.in_warm_subset(f"key:{i}") for i in range(200)}
        second = {
            (f"key:{i}", router.in_warm_subset(f"key:{i}"))
            for i in range(200)
        }
        self.assertEqual(
            first,
            {flag for _, flag in second},
        )
        self.assertTrue(any(flag for flag in first))
        self.assertFalse(all(first))

    def test_fallback_to_old_cluster_avoids_double_origin(self) -> None:
        router = build_router()
        router.set_warm_fraction(1.0)
        key = "hot-key"
        router.old.put(key)
        origin_before = router.origin.calls

        result = router.route(key)
        self.assertEqual(result.outcome, PEER_FALLBACK_HIT)
        self.assertEqual(router.origin.calls, origin_before)
        self.assertTrue(router.new.get(key))

        second = router.route(key)
        self.assertEqual(second.outcome, NEW_HIT)

    def test_unknown_key_fetches_origin_and_backfills_both(self) -> None:
        router = build_router()
        router.set_warm_fraction(1.0)
        result = router.route("missing")
        self.assertEqual(result.outcome, ORIGIN_FETCH)
        self.assertEqual(router.origin.calls, 1)
        self.assertTrue(router.new.get("missing"))
        self.assertTrue(router.old.get("missing"))

    def test_non_warm_traffic_stays_on_old_cluster(self) -> None:
        router = build_router()
        router.old.put("legacy")
        result = router.route("legacy")
        self.assertEqual(result.outcome, OLD_HIT)
        self.assertEqual(result.served_by, "old")

    def test_origin_overload_counts_as_error(self) -> None:
        old = CacheCluster("old", capacity=4, shard_count=4)
        new = CacheCluster("new", capacity=4, shard_count=4)
        budget = OriginBudget(baseline_per_tick=1.0, window_ticks=1)
        router = DualClusterRouter(
            old, new, Origin(), budget, LatencyModel()
        )
        router.set_warm_fraction(1.0)
        router.budget.begin_tick()
        router.budget.acquire()
        router.budget.acquire()
        result = router.route("absent-key")
        self.assertEqual(result.outcome, ERROR)
        self.assertTrue(result.is_error)


class RouterCutoverTest(unittest.TestCase):
    def test_after_cutover_new_cluster_serves_independently(self) -> None:
        router = build_router()
        router.old.put("only-in-old")
        router.new.put("only-in-new")
        router.cut_over = True

        hit = router.route("only-in-new")
        self.assertEqual(hit.outcome, NEW_HIT)

        miss = router.route("only-in-old")
        self.assertEqual(miss.outcome, ORIGIN_FETCH)
        self.assertTrue(router.new.get("only-in-old"))


if __name__ == "__main__":
    unittest.main()
