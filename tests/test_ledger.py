import unittest

from async_cancel import OccupancyLedger


class LedgerTests(unittest.TestCase):
    def test_release_returns_resources(self):
        ledger = OccupancyLedger()
        slot = ledger.acquire("r1", kind="slot", size=4096)
        buffer = ledger.acquire("r1", kind="buffer", size=1024)
        self.assertEqual(ledger.snapshot()["slots_in_use"], 1)
        self.assertEqual(ledger.snapshot()["buffers_in_use"], 1)
        self.assertEqual(ledger.accounted_bytes, 5120)
        self.assertTrue(ledger.release(slot))
        self.assertTrue(ledger.release(buffer.hold_id))
        self.assertFalse(ledger.release(buffer))
        self.assertTrue(ledger.is_empty)

    def test_liquidate_returns_per_request_proof(self):
        ledger = OccupancyLedger()
        ledger.acquire("r1", kind="slot", size=0)
        ledger.acquire("r1", kind="buffer", size=131072)
        ledger.acquire("r1", kind="hold", size=131072)
        ledger.acquire("r2", kind="buffer", size=2048)
        proof = ledger.liquidate("r1")
        self.assertEqual(proof.holds_total, 3)
        self.assertEqual(proof.holds_liquidated, 3)
        self.assertEqual(proof.accounted_bytes, 262144)
        self.assertEqual(proof.slots_returned, 1)
        self.assertEqual(proof.buffers_returned, 1)
        self.assertTrue(proof.ledger_zero)
        self.assertEqual(ledger.outstanding("r2"), 1)

    def test_requests_are_isolated(self):
        ledger = OccupancyLedger()
        ledger.acquire("r1", kind="buffer", size=10)
        ledger.acquire("r2", kind="buffer", size=20)
        first = ledger.liquidate("r1")
        self.assertTrue(first.ledger_zero)
        self.assertEqual(ledger.outstanding("r1"), 0)
        self.assertEqual(ledger.outstanding("r2"), 1)
        self.assertEqual(ledger.accounted_bytes, 20)

    def test_invalid_holds_are_rejected(self):
        ledger = OccupancyLedger()
        with self.assertRaises(ValueError):
            ledger.acquire("r1", kind="other")
        with self.assertRaises(ValueError):
            ledger.acquire("r1", size=-1)

    def test_high_water_marks_are_observable(self):
        ledger = OccupancyLedger()
        for index in range(4):
            ledger.acquire("r1", kind="slot", size=16)
        ledger.liquidate("r1")
        snapshot = ledger.snapshot()
        self.assertEqual(snapshot["peak_slots"], 4)
        self.assertEqual(snapshot["peak_bytes"], 64)
        self.assertTrue(snapshot["ledger_zero"])


if __name__ == "__main__":
    unittest.main()
