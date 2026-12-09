import asyncio
import unittest

from async_cancel import (
    AsyncCancellationRuntime,
    CancellationStatus,
    CancelledRequest,
)


class RuntimeCancellationTests(unittest.IsolatedAsyncioTestCase):
    async def test_propagation_confirmation_and_liquidation(self):
        runtime = AsyncCancellationRuntime()
        acknowledgements = []

        async def downstream(context, deadline):
            self.assertGreater(deadline, 0)
            await asyncio.sleep(0)
            acknowledgements.append((context.request_id, context.cancelled))
            return True

        runtime.register_hop("downstream-rpc", downstream)

        async def body(context):
            context.hold(kind="slot", size=0, label="work-slot")
            context.hold(kind="buffer", size=131072, label="request-buffer")
            context.hold(kind="hold", size=131072, label="request-state")
            await context.sleep(30)

        handle = runtime.submit(body, request_id="r1")
        await asyncio.sleep(0.001)
        receipt = await runtime.cancel("r1")

        self.assertEqual(receipt.status, CancellationStatus.CONFIRMED_CANCELLED)
        self.assertTrue(receipt.confirmed)
        self.assertEqual(receipt.hops, ("downstream-rpc", "runtime.confirmation-barrier"))
        self.assertEqual(acknowledgements, [("r1", True)])
        self.assertEqual(receipt.holds_total, 3)
        self.assertEqual(receipt.holds_liquidated, 3)
        self.assertEqual(receipt.accounted_bytes, 262144)
        self.assertTrue(receipt.ledger_zero)
        self.assertTrue(handle.done)
        self.assertEqual(runtime.snapshot()["accounted_bytes"], 0)

    async def test_cancel_after_completion_is_truthful(self):
        runtime = AsyncCancellationRuntime()

        async def body(context):
            context.hold(kind="buffer", size=4096)
            await context.sleep(0.002)
            return {"checksum": 255}

        handle = runtime.submit(body, request_id="done")
        result = await handle
        receipt = await runtime.cancel("done")

        self.assertEqual(receipt.status, CancellationStatus.COMPLETED)
        self.assertFalse(receipt.confirmed)
        self.assertEqual(receipt.result, result)
        self.assertEqual(receipt.accounted_bytes, 4096)
        self.assertTrue(receipt.ledger_zero)
        self.assertEqual(handle.outstanding_holds, 0)

    async def test_repeat_cancel_returns_original_proof(self):
        runtime = AsyncCancellationRuntime()

        async def body(context):
            context.hold(kind="buffer", size=8192)
            await context.sleep(10)

        runtime.submit(body, request_id="r1")
        await asyncio.sleep(0.001)
        first = await runtime.cancel("r1")
        second = await runtime.cancel("r1")

        self.assertEqual(first.status, CancellationStatus.CONFIRMED_CANCELLED)
        self.assertEqual(second.status, CancellationStatus.ALREADY_CANCELLED)
        self.assertTrue(second.confirmed)
        self.assertEqual(second.liquidation, first.liquidation)
        self.assertEqual(second.accounted_bytes, first.accounted_bytes)

    async def test_concurrent_cancel_calls_share_one_confirmation(self):
        runtime = AsyncCancellationRuntime()
        hop_calls = 0

        async def hop(context, deadline):
            nonlocal hop_calls
            hop_calls += 1
            await asyncio.sleep(0.001)
            return True

        runtime.register_hop("downstream", hop)

        async def body(context):
            context.hold(kind="slot", size=1024)
            await context.sleep(10)

        runtime.submit(body, request_id="r1")
        await asyncio.sleep(0.001)
        first_call = asyncio.create_task(runtime.cancel("r1"))
        await asyncio.sleep(0)
        second = await runtime.cancel("r1")
        first = await first_call

        self.assertTrue(first.confirmed)
        self.assertTrue(second.confirmed)
        self.assertEqual(second.status, CancellationStatus.ALREADY_CANCELLED)
        self.assertEqual(hop_calls, 1)

    async def test_failed_propagation_is_reported_unconfirmed(self):
        runtime = AsyncCancellationRuntime()

        async def rejecting_hop(context, deadline):
            await asyncio.sleep(0)
            return False

        runtime.register_hop("downstream", rejecting_hop)

        async def body(context):
            context.hold(kind="buffer", size=1024)
            await context.sleep(10)

        runtime.submit(body, request_id="r1")
        await asyncio.sleep(0.001)
        receipt = await runtime.cancel("r1")

        self.assertEqual(receipt.status, CancellationStatus.CANCELLED_UNCONFIRMED)
        self.assertFalse(receipt.confirmed)
        self.assertFalse(receipt.propagation[0].acknowledged)
        self.assertFalse(receipt.propagation[-1].acknowledged)
        self.assertTrue(receipt.ledger_zero)

    async def test_unknown_request_has_explicit_status(self):
        runtime = AsyncCancellationRuntime()
        receipt = await runtime.cancel("missing")
        self.assertEqual(receipt.status, CancellationStatus.NOT_FOUND)
        self.assertFalse(receipt.confirmed)
        self.assertIn("unknown", receipt.reason)

    async def test_cancel_all_settles_every_request(self):
        runtime = AsyncCancellationRuntime()

        async def body(context):
            context.hold(kind="buffer", size=100)
            await context.sleep(10)

        for index in range(6):
            runtime.submit(body, request_id=f"r{index}")
        await asyncio.sleep(0.001)
        receipts = await runtime.cancel_all()
        self.assertEqual(len(receipts), 6)
        self.assertTrue(all(receipt.confirmed for receipt in receipts))
        self.assertTrue(await runtime.wait_for_quiescence(timeout=1.0))

    async def test_handler_leak_is_liquidated_on_completion(self):
        runtime = AsyncCancellationRuntime()

        async def body(context):
            context.hold(kind="buffer", size=2048)
            return "ok"

        handle = runtime.submit(body, request_id="leaky")
        self.assertEqual(await handle, "ok")
        self.assertEqual(handle.outstanding_holds, 0)
        self.assertTrue(runtime.ledger.is_empty)
        self.assertTrue(runtime.snapshot()["ledger_zero"])

    async def test_external_task_cancel_is_not_reported_as_confirmed(self):
        runtime = AsyncCancellationRuntime()

        async def body(context):
            context.hold(kind="buffer", size=1024)
            await context.sleep(10)

        handle = runtime.submit(body, request_id="external")
        await asyncio.sleep(0.001)
        handle.task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await handle
        receipt = await runtime.cancel("external")
        self.assertEqual(receipt.status, CancellationStatus.CANCELLED_UNCONFIRMED)
        self.assertFalse(receipt.confirmed)
        self.assertTrue(receipt.ledger_zero)

    async def test_context_raises_cancelled_request(self):
        runtime = AsyncCancellationRuntime()
        seen = []

        async def body(context):
            try:
                await context.sleep(10)
            except CancelledRequest as exc:
                seen.append(exc.request_id)
                raise

        handle = runtime.submit(body, request_id="r1")
        await asyncio.sleep(0.001)
        await runtime.cancel("r1")
        with self.assertRaises(asyncio.CancelledError):
            await handle
        self.assertEqual(seen, ["r1"])


if __name__ == "__main__":
    unittest.main()
