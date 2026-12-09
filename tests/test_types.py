import unittest

from async_cancel import (
    CancelReceipt,
    CancellationStatus,
    LiquidationProof,
    PropagationHop,
)


class ReceiptTests(unittest.TestCase):
    def test_confirmed_receipt_is_truthy_and_lists_hops(self):
        proof = LiquidationProof(
            holds_total=3, holds_liquidated=3, ledger_zero=True
        )
        receipt = CancelReceipt(
            request_id="r1",
            status=CancellationStatus.CONFIRMED_CANCELLED,
            confirmed=True,
            propagation=(
                PropagationHop("downstream", True, 0.1),
                PropagationHop("runtime.confirmation-barrier", True, 0.0),
            ),
            liquidation=proof,
        )
        self.assertTrue(receipt)
        self.assertEqual(receipt.hops, ("downstream", "runtime.confirmation-barrier"))
        self.assertEqual(receipt.holds_liquidated, 3)
        self.assertEqual(receipt.accounted_bytes, 0)
        self.assertEqual(receipt.status, "confirmed_cancelled")

    def test_unconfirmed_receipt_is_falsey(self):
        receipt = CancelReceipt(
            request_id="r1",
            status=CancellationStatus.CANCELLED_UNCONFIRMED,
            confirmed=False,
            reason="hop timed out",
        )
        self.assertFalse(receipt)
        self.assertFalse(receipt.ledger_zero)

    def test_as_dict_contains_auditable_evidence(self):
        receipt = CancelReceipt(
            request_id="r1",
            status=CancellationStatus.CONFIRMED_CANCELLED,
            confirmed=True,
            deferred=1,
            liquidation=LiquidationProof(1, 1, 262144, 0, 1, True),
        )
        data = receipt.as_dict()
        self.assertEqual(data["status"], "confirmed_cancelled")
        self.assertEqual(data["deferred"], 1)
        self.assertEqual(data["liquidation"]["accounted_bytes"], 262144)
        self.assertTrue(data["liquidation"]["ledger_zero"])

    def test_partial_liquidation_is_not_complete(self):
        proof = LiquidationProof(holds_total=2, holds_liquidated=1)
        self.assertFalse(proof.complete)
        proof = LiquidationProof(1, 1, ledger_zero=True)
        self.assertTrue(proof.complete)
        proof = LiquidationProof(1, 1, ledger_zero=True, timed_out=True)
        self.assertFalse(proof.complete)


if __name__ == "__main__":
    unittest.main()
