import threading
import time
import unittest

from router_migration import (
    DualGenerationRouter,
    GenState,
    Instance,
    MigrationConfig,
    RouteRequest,
    RouterUnavailableError,
)


def make_router(**config_kwargs):
    old_hits = []
    new_hits = []
    handlers = {}

    def default_old(payload):
        old_hits.append(payload)
        return ("old", payload)

    def default_new(payload):
        new_hits.append(payload)
        return ("new", payload)

    handlers["old"] = default_old
    handlers["new"] = default_new

    def old_handler(payload):
        return handlers["old"](payload)

    def new_handler(payload):
        return handlers["new"](payload)

    router = DualGenerationRouter(
        old=Instance("old", 1, old_handler),
        new=Instance("new", 2, new_handler),
        config=MigrationConfig(**config_kwargs),
    )
    return router, old_hits, new_hits, handlers


class RouterLifecycleTest(unittest.TestCase):
    def test_idle_traffic_all_goes_to_old_generation(self):
        router, old_hits, new_hits, _handlers = make_router()
        for index in range(50):
            self.assertEqual(router.dispatch(RouteRequest(f"k{index}")), ("old", None))
        self.assertEqual(len(old_hits), 50)
        self.assertEqual(new_hits, [])

    def test_shadow_invokes_new_without_changing_response(self):
        router, old_hits, new_hits, _handlers = make_router()
        router.begin_shadow()
        result = router.dispatch(RouteRequest("k1", payload="p1"))
        self.assertEqual(result, ("old", "p1"))
        self.assertEqual(old_hits, ["p1"])
        self.assertEqual(new_hits, ["p1"])
        self.assertEqual(router.table.state, GenState.SHADOW)

    def test_ramp_splits_traffic_and_rollback_restores_all_to_old(self):
        router, old_hits, new_hits, _handlers = make_router()
        router.begin_shadow()
        router.begin_ramp(50)
        for index in range(400):
            result = router.dispatch(RouteRequest(f"k{index}", payload=index))
            self.assertIn(result[0], ("old", "new"))
        self.assertTrue(0.3 < len(new_hits) / 400 < 0.7)

        router.rollback()
        new_after_rollback = len(new_hits)
        for index in range(100):
            self.assertEqual(
                router.dispatch(RouteRequest(f"rb{index}")), ("old", None)
            )
        self.assertEqual(len(new_hits), new_after_rollback)
        self.assertEqual(router.table.state, GenState.ROLLED_BACK)
        self.assertEqual(router.table.ramp_percent, 0)

    def test_promote_sends_everything_to_new_and_drains_inflight(self):
        router, _old_hits, _new_hits, handlers = make_router()
        router.begin_shadow()
        router.begin_ramp(10)
        entered = threading.Event()
        release = threading.Event()

        def slow_handler(_payload):
            entered.set()
            release.wait(timeout=2.0)
            return ("old", "slow")

        handlers["old"] = slow_handler
        worker = threading.Thread(
            target=router.dispatch, args=(RouteRequest("slow", payload="x"),)
        )
        worker.start()
        self.assertTrue(entered.wait(1.0))

        table = router.promote()
        self.assertFalse(router.wait_drain(timeout_s=0.05))
        self.assertEqual(router.inflight, 1)
        release.set()
        worker.join(1.0)
        self.assertTrue(router.wait_drain())
        self.assertEqual(table.state, GenState.PROMOTED)
        self.assertEqual(router.dispatch(RouteRequest("after")), ("new", None))
        self.assertIsNotNone(router.metrics.snapshot().convergence_ms)

    def test_dedupe_key_executes_handler_once_even_under_concurrency(self):
        router, old_hits, _new_hits, _handlers = make_router()
        barrier = threading.Barrier(8)

        def worker():
            barrier.wait()
            return router.dispatch(
                RouteRequest("anything", payload="once", dedupe_key="job-42")
            )

        threads = [threading.Thread(target=worker) for _ in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=2.0)
        self.assertEqual(len(old_hits), 1)
        report = router.metrics.snapshot()
        self.assertEqual(report.duplicates, 7)

    def test_new_generation_failure_fails_over_to_old_and_counts_misroute(self):
        router, old_hits, new_hits, handlers = make_router()
        router.begin_shadow()
        router.begin_ramp(100)

        def broken_new(_payload):
            raise RuntimeError("new generation broken")

        handlers["new"] = broken_new
        result = router.dispatch(RouteRequest("k1", payload="fallback"))
        self.assertEqual(result, ("old", "fallback"))
        report = router.metrics.snapshot()
        self.assertEqual(report.misroutes, 1)

    def test_shadow_failure_does_not_break_primary_response(self):
        router, _old_hits, _new_hits, handlers = make_router()
        router.begin_shadow()

        def broken_shadow(_payload):
            raise RuntimeError("shadow boom")

        handlers["new"] = broken_shadow
        self.assertEqual(router.dispatch(RouteRequest("k", payload="ok")), ("old", "ok"))
        self.assertEqual(router.metrics.snapshot().misroutes, 1)

    def test_bounded_queue_rejects_after_acquire_timeout(self):
        config = MigrationConfig(queue_capacity=1, acquire_timeout_s=0.05)
        handlers = {}

        def default_old(_payload):
            return handlers["old"](_payload)

        router = DualGenerationRouter(
            old=Instance("old", 1, default_old),
            new=Instance("new", 2, lambda _p: "ok"),
            config=config,
        )
        handlers["old"] = lambda _p: "ok"
        hold = threading.Event()
        entered = threading.Event()

        def slow(_payload):
            entered.set()
            hold.wait(timeout=1.0)
            return "done"

        handlers["old"] = slow
        worker = threading.Thread(target=router.dispatch, args=(RouteRequest("a"),))
        worker.start()
        self.assertTrue(entered.wait(1.0))
        with self.assertRaises(RouterUnavailableError):
            router.dispatch(RouteRequest("b"))
        hold.set()
        worker.join(1.0)
        report = router.metrics.snapshot()
        self.assertEqual(report.errors, 1)
        self.assertEqual(report.duplicates, 0)

    def test_terminal_handler_failure_is_counted_as_error(self):
        router, _old_hits, _new_hits, handlers = make_router()

        def broken_old(_payload):
            raise RuntimeError("old generation down")

        handlers["old"] = broken_old
        with self.assertRaises(RuntimeError):
            router.dispatch(RouteRequest("k1"))
        report = router.metrics.snapshot()
        self.assertEqual(report.errors, 1)
        self.assertEqual(report.misroutes, 0)
        self.assertFalse(report.healthy)

    def test_failed_request_is_not_cached_for_dedupe(self):
        router, old_hits, _new_hits, handlers = make_router()
        attempts = {"count": 0}

        def flaky(_payload):
            attempts["count"] += 1
            if attempts["count"] == 1:
                raise RuntimeError("transient")
            return ("old", "recovered")

        handlers["old"] = flaky
        with self.assertRaises(RuntimeError):
            router.dispatch(RouteRequest("k", dedupe_key="job-1"))
        result = router.dispatch(RouteRequest("k", dedupe_key="job-1"))
        self.assertEqual(result, ("old", "recovered"))
        self.assertEqual(attempts["count"], 2)

    def test_full_migration_finishes_with_clean_sla(self):
        router, _old_hits, _new_hits, _handlers = make_router()
        router.begin_shadow()
        router.begin_ramp(1)
        for percent in (5, 25, 50, 100):
            router.set_ramp(percent)
            for index in range(300):
                router.dispatch(RouteRequest(f"{percent}-{index}", payload=index))
        table, converged = router.promote_and_drain()
        self.assertTrue(converged)
        self.assertEqual(table.state, GenState.PROMOTED)
        report = router.metrics.snapshot()
        self.assertTrue(report.healthy)
        self.assertEqual(report.errors, 0)
        self.assertEqual(report.misroutes, 0)
        self.assertEqual(report.duplicates, 0)


if __name__ == "__main__":
    unittest.main()
