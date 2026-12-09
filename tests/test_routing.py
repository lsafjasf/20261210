"""Routing and single-generation guarantees."""

import unittest

from plugin_runtime import (
    CrossGenerationError,
    GenerationRegistry,
    GrayRouter,
    PluginRuntime,
    Request,
    RequestContext,
    Response,
)


def make_handler(name, ok=True):
    def handler(request):
        return Response(
            payload=f"{name}:{request.payload}",
            ok=ok,
            generation=name,
            request_id=request.request_id,
        )

    return handler


def build_runtime():
    registry = GenerationRegistry()
    registry.register("gen-1", make_handler("gen-1"))
    registry.register("gen-2", make_handler("gen-2"))
    router = GrayRouter(registry, default_generation="gen-1")
    router.pin("batch-a", "gen-1")
    router.pin("batch-b", "gen-2")
    return PluginRuntime(registry, router)


class TestTaggedRouting(unittest.TestCase):
    def test_two_batches_land_on_different_generations(self):
        runtime = build_runtime()
        resp_a = runtime.execute(Request(payload="x", traffic_tag="batch-a"))
        resp_b = runtime.execute(Request(payload="x", traffic_tag="batch-b"))
        self.assertEqual(resp_a.generation, "gen-1")
        self.assertEqual(resp_b.generation, "gen-2")

    def test_routing_is_deterministic_per_tag(self):
        runtime = build_runtime()
        for _ in range(200):
            resp = runtime.execute(Request(payload="x", traffic_tag="batch-b"))
            self.assertEqual(resp.generation, "gen-2")

    def test_untagged_traffic_uses_default_generation(self):
        runtime = build_runtime()
        resp = runtime.execute(Request(payload="x"))
        self.assertEqual(resp.generation, "gen-1")

    def test_unpinned_tag_uses_default_generation(self):
        runtime = build_runtime()
        resp = runtime.execute(Request(payload="x", traffic_tag="batch-c"))
        self.assertEqual(resp.generation, "gen-1")


class TestSingleGenerationGuarantee(unittest.TestCase):
    def test_context_cannot_be_rebound(self):
        ctx = RequestContext(Request(payload="x"))
        ctx.bind("gen-1")
        with self.assertRaises(CrossGenerationError):
            ctx.bind("gen-2")

    def test_response_from_wrong_generation_is_rejected(self):
        registry = GenerationRegistry()
        # A faulty handler that stamps the wrong generation.
        registry.register("gen-1", make_handler("gen-2"))
        router = GrayRouter(registry, default_generation="gen-1")
        runtime = PluginRuntime(registry, router)
        with self.assertRaises(CrossGenerationError):
            runtime.execute(Request(payload="x"))

    def test_every_response_matches_its_routed_generation(self):
        runtime = build_runtime()
        tags = [None, "batch-a", "batch-b"]
        for i in range(300):
            tag = tags[i % len(tags)]
            resp = runtime.execute(Request(payload=i, traffic_tag=tag))
            expected = "gen-2" if tag == "batch-b" else "gen-1"
            self.assertEqual(resp.generation, expected)
            self.assertTrue(resp.payload.startswith(expected))


if __name__ == "__main__":
    unittest.main()
