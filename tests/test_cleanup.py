import asyncio
import unittest

from async_cancel import AsyncCancellationRuntime, CancellationStatus, CancelledRequest


class DeferredCleanupTests(unittest.IsolatedAsyncioTestCase):
    async def test_confirmation_survives_deferred_low_priority_cleanup(self):
        runtime = AsyncCancellationRuntime()
        gate = asyncio.Event()
        drained = []

        async def low_priority_cleanup():
            await gate.wait()
            drained.append("drained")

        async def body(context):
            context.hold(kind="buffer", size=4096)
            context.defer_cleanup(low_priority_cleanup, label="trace-flush")
            await context.sleep(10)

        runtime.submit(body, request_id="r1")
        await asyncio.sleep(0.001)
        receipt = await runtime.cancel("r1")

        self.assertEqual(receipt.status, CancellationStatus.CONFIRMED_CANCELLED)
        self.assertTrue(receipt.confirmed)
        self.assertEqual(receipt.deferred, 1)
        self.assertTrue(receipt.ledger_zero)
        self.assertEqual(drained, [])
        self.assertFalse(await runtime.wait_for_quiescence(timeout=0.05))

        gate.set()
        self.assertTrue(await runtime.wait_for_quiescence(timeout=1.0))
        self.assertEqual(drained, ["drained"])
        self.assertEqual(runtime.snapshot()["cleanup_pending"], 0)

    async def test_cleanup_runs_after_normal_completion(self):
        runtime = AsyncCancellationRuntime()
        cleaned = []

        async def cleanup():
            await asyncio.sleep(0)
            cleaned.append(True)

        async def body(context):
            context.defer_cleanup(cleanup, low_priority=False)
            return 7

        handle = runtime.submit(body, request_id="normal")
        self.assertEqual(await handle, 7)
        self.assertTrue(await runtime.wait_for_quiescence(timeout=1.0))
        self.assertEqual(cleaned, [True])

    async def test_wait_event_cooperates_with_cancellation(self):
        runtime = AsyncCancellationRuntime()
        never = asyncio.Event()

        async def body(context):
            context.hold(kind="slot", size=0)
            await context.wait_event(never)

        handle = runtime.submit(body, request_id="wait")
        await asyncio.sleep(0.001)
        receipt = await runtime.cancel("wait")
        self.assertTrue(receipt.confirmed)
        with self.assertRaises(CancelledRequest):
            await handle

    async def test_cleanup_priority_is_high_first(self):
        runtime = AsyncCancellationRuntime()
        order = []

        def make(label, priority, low_priority):
            async def cleanup():
                order.append(label)

            return lambda context: context.defer_cleanup(
                cleanup, label=label, priority=priority, low_priority=low_priority
            )

        async def body(context):
            make("low", 5, True)(context)
            make("high", 5, False)(context)
            context.hold(kind="buffer", size=1)
            await context.sleep(10)

        runtime.submit(body, request_id="priority")
        await asyncio.sleep(0.001)
        receipt = await runtime.cancel("priority")
        self.assertEqual(receipt.deferred, 2)
        self.assertTrue(await runtime.wait_for_quiescence(timeout=1.0))
        self.assertEqual(order, ["high", "low"])


if __name__ == "__main__":
    unittest.main()
