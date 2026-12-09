import threading
import time
import unittest

from router_migration import (
    DualGenerationRouter,
    Instance,
    MigrationConfig,
    RouteRequest,
)


class ConcurrentMigrationTest(unittest.TestCase):
    def test_concurrent_ramp_keeps_sla_and_no_duplicates(self):
        def old_handler(payload):
            time.sleep(0.0005)
            return ("v1", payload)

        def new_handler(payload):
            time.sleep(0.0005)
            return ("v2", payload)

        router = DualGenerationRouter(
            old=Instance("old", 1, old_handler),
            new=Instance("new", 2, new_handler),
            config=MigrationConfig(queue_capacity=64, acquire_timeout_s=1.0),
        )
        router.begin_shadow()
        router.begin_ramp(10)

        stop = threading.Event()
        errors = []

        def worker(worker_id):
            sequence = 0
            while not stop.is_set():
                request = RouteRequest(
                    key=f"w{worker_id}-{sequence}",
                    payload=sequence,
                    dedupe_key=f"w{worker_id}-job-{sequence}",
                )
                try:
                    router.dispatch(request)
                except Exception as exc:  # pragma: no cover - 压测不应出现异常
                    errors.append(exc)
                sequence += 1

        threads = [threading.Thread(target=worker, args=(index,)) for index in range(8)]
        for thread in threads:
            thread.start()

        for percent in (25, 50, 90, 100):
            time.sleep(0.05)
            router.set_ramp(percent)

        stop.set()
        for thread in threads:
            thread.join(timeout=2.0)
        table, converged = router.promote_and_drain()

        report = router.metrics.snapshot()
        self.assertEqual(errors, [])
        self.assertTrue(converged)
        self.assertEqual(table.state.value, "promoted")
        self.assertEqual(report.errors, 0)
        self.assertEqual(report.misroutes, 0)
        self.assertEqual(report.duplicates, 0)
        self.assertIsNotNone(report.normal_p99_ms)
        self.assertLessEqual(report.normal_p99_ms, 200.0)
        self.assertGreater(report.total, 100)


if __name__ == "__main__":
    unittest.main()
