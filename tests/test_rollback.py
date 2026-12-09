"""Error-rate breach, automatic rollback, and throughput constraints."""

import threading
import time
import unittest

from plugin_runtime import (
    ErrorRateMonitor,
    GenerationRegistry,
    GrayRouter,
    PluginRuntime,
    Request,
    Response,
)


def make_handler(name, ok=True, delay=0.0):
    def handler(request):
        if delay:
            time.sleep(delay)
        return Response(
            payload=f"{name}:{request.payload}",
            ok=ok,
            generation=name,
            request_id=request.request_id,
        )

    return handler


def build_runtime(gen2_ok=True, min_samples=100, gen2_delay=0.0):
    registry = GenerationRegistry()
    registry.register("gen-1", make_handler("gen-1"))
    registry.register("gen-2", make_handler("gen-2", ok=gen2_ok, delay=gen2_delay))
    router = GrayRouter(registry, default_generation="gen-1")
    router.pin("batch-a", "gen-1")
    router.pin("batch-b", "gen-2")
    runtime = PluginRuntime(registry, router)
    runtime.monitor = ErrorRateMonitor(
        window_seconds=10.0,
        threshold=0.001,
        min_samples=min_samples,
        on_breach=lambda gen, rate: runtime.schedule_rollback(gen, rate),
    )
    return runtime


def run_gray_traffic(runtime, count=100):
    for i in range(count):
        runtime.execute(Request(payload=i, traffic_tag="batch-b"))
    assert runtime.rollback_done.wait(timeout=5.0), "rollback did not fire"


class TestErrorRateMonitor(unittest.TestCase):
    def test_no_breach_below_threshold(self):
        breaches = []
        monitor = ErrorRateMonitor(
            threshold=0.001, min_samples=100,
            on_breach=lambda g, r: breaches.append(g),
        )
        for _ in range(10000):
            monitor.record("gen-2", ok=True)
        self.assertEqual(breaches, [])
        self.assertEqual(monitor.error_rate("gen-2"), 0.0)

    def test_breach_at_threshold_fires_once(self):
        breaches = []
        monitor = ErrorRateMonitor(
            threshold=0.001, min_samples=100,
            on_breach=lambda g, r: breaches.append((g, r)),
        )
        for _ in range(999):
            monitor.record("gen-2", ok=True)
        monitor.record("gen-2", ok=False)  # 1/1000 = 0.1%
        self.assertEqual(len(breaches), 1)
        self.assertGreaterEqual(breaches[0][1], 0.001)
        monitor.record("gen-2", ok=False)
        self.assertEqual(len(breaches), 1)  # no double-fire

    def test_min_samples_gate(self):
        breaches = []
        monitor = ErrorRateMonitor(
            threshold=0.001, min_samples=100,
            on_breach=lambda g, r: breaches.append(g),
        )
        monitor.record("gen-2", ok=False)  # 1/1 = 100% but too few samples
        self.assertEqual(breaches, [])


class TestAutomaticRollback(unittest.TestCase):
    def test_failing_gray_generation_is_rolled_back(self):
        runtime = build_runtime(gen2_ok=False)
        run_gray_traffic(runtime)
        # 100% error rate >> 0.1% threshold: rollback must have fired.
        self.assertIsNotNone(runtime.last_rollback)
        self.assertEqual(runtime.last_rollback.generation, "gen-2")
        self.assertNotIn("gen-2", runtime.registry.generations())

    def test_rollback_completes_within_3_seconds(self):
        runtime = build_runtime(gen2_ok=False)
        run_gray_traffic(runtime)
        self.assertTrue(runtime.last_rollback.met_deadline)
        self.assertLess(runtime.last_rollback.elapsed_seconds, 3.0)

    def test_traffic_falls_back_to_stable_generation_after_rollback(self):
        runtime = build_runtime(gen2_ok=False)
        run_gray_traffic(runtime)
        # batch-b's pin is gone; it now lands on the stable generation.
        resp = runtime.execute(Request(payload="after", traffic_tag="batch-b"))
        self.assertEqual(resp.generation, "gen-1")
        self.assertEqual(runtime.router.pins(), {"batch-a": "gen-1"})

    def test_rollback_drains_inflight_requests(self):
        runtime = build_runtime(gen2_ok=True, min_samples=100, gen2_delay=0.05)

        def worker():
            for i in range(20):
                runtime.execute(Request(payload=i, traffic_tag="batch-b"))

        threads = [threading.Thread(target=worker) for _ in range(4)]
        for t in threads:
            t.start()
        time.sleep(0.02)  # let some requests get in flight
        start = time.monotonic()
        result = runtime.rollback_controller.rollback("gen-2")
        elapsed = time.monotonic() - start
        for t in threads:
            t.join()
        self.assertLess(elapsed, 3.0)
        self.assertTrue(result.met_deadline)
        self.assertEqual(runtime.inflight.count("gen-2"), 0)

    def test_stable_generation_unaffected_by_gray_rollback(self):
        runtime = build_runtime(gen2_ok=False)
        run_gray_traffic(runtime)
        resp = runtime.execute(Request(payload="s", traffic_tag="batch-a"))
        self.assertEqual(resp.generation, "gen-1")
        self.assertEqual(runtime.monitor.error_rate("gen-1"), 0.0)


class TestThroughputBudget(unittest.TestCase):
    def test_gray_routing_overhead_keeps_throughput_above_75_percent(self):
        # Realistic plugin workload (~tens of microseconds), so the
        # measurement reflects routing overhead, not interpreter noise.
        def workload_handler(request):
            total = 0
            for i in range(1000):
                total += i * i
            return Response(
                payload=total, ok=True,
                generation="gen-1", request_id=request.request_id,
            )

        registry = GenerationRegistry()
        registry.register("gen-1", workload_handler)
        registry.register("gen-2", make_handler("gen-2"))
        router = GrayRouter(registry, default_generation="gen-1")
        router.pin("batch-b", "gen-2")
        runtime = PluginRuntime(registry, router)

        n = 5000
        req = Request(payload="x", traffic_tag="batch-b")

        start = time.perf_counter()
        for _ in range(n):
            workload_handler(req)
        baseline = n / (time.perf_counter() - start)

        start = time.perf_counter()
        for _ in range(n):
            runtime.execute(req)
        gray = n / (time.perf_counter() - start)

        self.assertGreaterEqual(
            gray, baseline * 0.75,
            f"gray throughput {gray:.0f}/s below 75% of baseline {baseline:.0f}/s",
        )


if __name__ == "__main__":
    unittest.main()
