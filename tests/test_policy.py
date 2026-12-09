import itertools
import unittest

from arbitration.policy import (
    REASON_CAUSAL_DESCENDANT,
    REASON_HLC_LOGICAL_NEWER,
    REASON_HLC_PHYSICAL_NEWER,
    REASON_IDENTICAL_PAYLOAD,
    REASON_SINGLE_CANDIDATE,
    REASON_WRITE_ID_TIEBREAK,
    Candidate,
    PolicyError,
    arbitrate,
)


def cand(write_id, cluster="write-cluster-a", op="UPSERT", payload=None, gen=0, ts=1000, lc=0):
    return Candidate(write_id, cluster, op, payload if payload is not None else {"id": write_id}, gen, ts, lc)


class PolicyDeterminismTests(unittest.TestCase):
    def test_physical_clock_orders_concurrent_writes(self):
        older = cand("w-old", ts=1000)
        newer = cand("w-new", cluster="write-cluster-b", ts=2000)
        decision = arbitrate("case-1", "biz-1", [older, newer])
        self.assertEqual(decision.winner.write_id, "w-new")
        self.assertEqual(decision.reason, REASON_HLC_PHYSICAL_NEWER)
        self.assertIn("event_time_ms=2000", decision.explanation)

    def test_logical_clock_breaks_equal_physical_time(self):
        a = cand("w-a", ts=1000, lc=0)
        b = cand("w-b", cluster="write-cluster-b", ts=1000, lc=7)
        decision = arbitrate("case-1", "biz-1", [a, b])
        self.assertEqual(decision.winner.write_id, "w-b")
        self.assertEqual(decision.reason, REASON_HLC_LOGICAL_NEWER)

    def test_causal_descendant_beats_newer_physical_timestamp(self):
        ancestor = cand("w-ancestor", gen=0, ts=9000)
        descendant = cand("w-descendant", cluster="write-cluster-b", gen=1, ts=1000)
        decision = arbitrate("case-1", "biz-1", [ancestor, descendant])
        self.assertEqual(decision.winner.write_id, "w-descendant")
        self.assertEqual(decision.reason, REASON_CAUSAL_DESCENDANT)

    def test_unique_write_id_is_final_total_order(self):
        a = cand("w-aaa", ts=1000, lc=0)
        b = cand("w-bbb", cluster="write-cluster-b", ts=1000, lc=0)
        decision = arbitrate("case-1", "biz-1", [a, b])
        self.assertEqual(decision.winner.write_id, "w-bbb")
        self.assertEqual(decision.reason, REASON_WRITE_ID_TIEBREAK)

    def test_identical_payload_uses_canonical_representative_reason(self):
        shared = {"amount": 5, "tags": ["x"]}
        a = cand("w-aaa", payload=shared, ts=1000)
        b = cand("w-bbb", cluster="write-cluster-b", payload=dict(shared), ts=1000)
        decision = arbitrate("case-1", "biz-1", [a, b])
        self.assertEqual(decision.reason, REASON_IDENTICAL_PAYLOAD)
        self.assertEqual(decision.winner.write_id, "w-bbb")

    def test_single_candidate_is_explained(self):
        decision = arbitrate("case-1", "biz-1", [cand("w-only")])
        self.assertEqual(decision.reason, REASON_SINGLE_CANDIDATE)
        self.assertEqual(decision.winner.write_id, "w-only")
        self.assertTrue(decision.explanation)

    def test_input_order_does_not_change_decision(self):
        candidates = [
            cand("w-1", ts=1500, lc=2),
            cand("w-2", cluster="write-cluster-b", ts=1500, lc=2),
            cand("w-3", cluster="write-cluster-b", ts=2000, lc=0),
            cand("w-4", gen=2, ts=100),
        ]
        baseline = arbitrate("case-x", "biz-x", candidates)
        for perm in itertools.permutations(candidates):
            decision = arbitrate("case-x", "biz-x", list(perm))
            self.assertEqual(decision.decision_hash, baseline.decision_hash)
            self.assertEqual(decision.winner.write_id, "w-4")

    def test_invalid_inputs_and_config(self):
        with self.assertRaises(PolicyError):
            Candidate("", "c", "UPSERT", None, 0, 0, 0)
        with self.assertRaises(PolicyError):
            Candidate("w", "c", "NOPE", None, 0, 0, 0)
        with self.assertRaises(PolicyError):
            Candidate("w", "c", "UPSERT", None, -1, 0, 0)
        with self.assertRaises(PolicyError):
            arbitrate("", "biz", [cand("w")])
        with self.assertRaises(PolicyError):
            arbitrate("case", "", [cand("w")])
        with self.assertRaises(PolicyError):
            arbitrate("case", "biz", [])
        with self.assertRaises(PolicyError):
            arbitrate("case", "biz", [cand("w-dup"), cand("w-dup", cluster="write-cluster-b")])


if __name__ == "__main__":
    unittest.main()
