import asyncio
import unittest

from async_cancel import AsyncCancellationRuntime, CancellationStatus


class CancellationStormTests(unittest.IsolatedAsyncioTestCase):
    async def test_storm_converges_and_returns_all_occupancy(self):
        runtime = AsyncCancellationRuntime()
        total = 64
        completed_count = 16
        gates = [asyncio.Event() for _ in range(total)]

        async def body(context, index):
            context.hold(kind="slot", size=1024)
            context.hold(kind="buffer", size=8192)
            await context.wait_event(gates[index])
            return index

        handles = [
            runtime.submit(body, index, request_id=f"storm-{index}")
            for index in range(total)
        ]
        await asyncio.sleep(0.001)
        for index in range(completed_count):
            gates[index].set()
        completed = await asyncio.gather(
            *(handles[index] for index in range(completed_count))
        )
        self.assertEqual(completed, list(range(completed_count)))

        receipts = await asyncio.gather(
            *(
                runtime.cancel(f"storm-{index}")
                for index in range(completed_count, total)
            )
        )
        self.assertTrue(
            all(receipt.status == CancellationStatus.CONFIRMED_CANCELLED for receipt in receipts)
        )
        self.assertTrue(all(receipt.confirmed for receipt in receipts))
        self.assertTrue(await runtime.wait_for_quiescence(timeout=5.0))

        snapshot = runtime.snapshot()
        self.assertEqual(snapshot["accounted_bytes"], 0)
        self.assertEqual(snapshot["holds_total"], 0)
        self.assertTrue(snapshot["ledger_zero"])
        self.assertEqual(snapshot["completed"], completed_count)
        self.assertEqual(snapshot["cancelled"], total - completed_count)
        self.assertLessEqual(runtime.last_convergence_seconds or 0, 5.0)

    async def test_storm_peak_resources_are_bounded(self):
        runtime = AsyncCancellationRuntime()
        total = 32

        async def body(context):
            context.hold(kind="slot", size=0)
            context.hold(kind="buffer", size=4096)
            await context.sleep(0.01)

        for index in range(total):
            runtime.submit(body, request_id=f"peak-{index}")
        await asyncio.sleep(0.001)
        receipts = await runtime.cancel_all()
        self.assertEqual(len(receipts), total)
        self.assertTrue(all(receipt.confirmed for receipt in receipts))
        self.assertTrue(await runtime.wait_for_quiescence(timeout=5.0))
        self.assertLessEqual(runtime.snapshot()["peak_slots"], total)
        self.assertTrue(runtime.ledger.is_empty)


if __name__ == "__main__":
    unittest.main()
