import unittest

from arbitration import (
    CaseNotFoundError,
    CaseSealedError,
    ConflictArbitrationEngine,
    DuplicateWriteIdError,
)


def make_engine(delay=10_000):
    return ConflictArbitrationEngine(confirmation_delay_ms=delay)


class EngineSemanticsTests(unittest.TestCase):
    def test_two_cluster_pair_confirms_one_explainable_winner_once(self):
        eng = make_engine()
        a = eng.submit_write("biz-1", "w-a", "write-cluster-a", "UPSERT", {"v": 1}, event_time_ms=1000)
        eng.submit_write("biz-1", "w-b", "write-cluster-b", "UPSERT", {"v": 2}, event_time_ms=2000)
        decision = eng.confirm(a.case_id, now_ms=5000)
        self.assertEqual(decision.winner.write_id, "w-b")
        self.assertTrue(decision.explanation)
        self.assertEqual(len(decision.ranked), 2)
        self.assertEqual(len(eng.effects), 1)
        again = eng.confirm(a.case_id, now_ms=9000)
        self.assertEqual(again.decision_hash, decision.decision_hash)
        self.assertEqual(len(eng.effects), 1)

    def test_confirmed_case_rejects_late_new_write_without_rewrite(self):
        eng = make_engine()
        a = eng.submit_write("biz-1", "w-a", "write-cluster-a", "UPSERT", {"v": 1}, event_time_ms=1000)
        decision = eng.confirm(a.case_id, now_ms=5000)
        with self.assertRaises(CaseSealedError):
            eng.submit_write("biz-1", "w-late", "write-cluster-b", "UPSERT", {"v": 99}, event_time_ms=99999)
        kept = eng.get_decision(a.case_id)
        self.assertEqual(kept.decision_hash, decision.decision_hash)
        self.assertEqual(kept.winner.write_id, "w-a")
        self.assertEqual(len(eng.effects), 1)

    def test_new_round_creates_new_revision_and_keeps_old_decision(self):
        eng = make_engine()
        first = eng.submit_write("biz-1", "w-a", "write-cluster-a", "UPSERT", {"v": 1})
        old_decision = eng.confirm(first.case_id, now_ms=100)
        second = eng.submit_write("biz-1", "w-b", "write-cluster-b", "UPSERT", {"v": 2}, revision=1)
        self.assertNotEqual(first.case_id, second.case_id)
        new_decision = eng.confirm(second.case_id, now_ms=200)
        self.assertEqual(new_decision.winner.write_id, "w-b")
        self.assertEqual(eng.get_decision(first.case_id).decision_hash, old_decision.decision_hash)
        self.assertEqual(len(eng.effects), 2)

    def test_explicit_confirm_and_duplicate_replay_are_idempotent(self):
        eng = make_engine()
        a = eng.submit_write("biz-1", "w-a", "write-cluster-a", "UPSERT", {"v": 1})
        dup = eng.submit_write("biz-1", "w-a", "write-cluster-a", "UPSERT", {"v": 1})
        self.assertTrue(dup.duplicate)
        self.assertEqual(dup.candidate_count, 1)
        d1 = eng.confirm(a.case_id, now_ms=10)
        d2 = eng.confirm(a.case_id, now_ms=20)
        d3 = eng.confirm(a.case_id)
        self.assertEqual(d1.decision_hash, d2.decision_hash)
        self.assertEqual(d1.decision_hash, d3.decision_hash)
        self.assertEqual(d3.confirmed_at_ms, 10)
        self.assertEqual(len(eng.effects), 1)

    def test_delete_candidate_is_recorded_as_operation(self):
        eng = make_engine()
        a = eng.submit_write("biz-1", "w-a", "write-cluster-a", "UPSERT", {"v": 1}, event_time_ms=1000)
        eng.submit_write("biz-1", "w-b", "write-cluster-b", "DELETE", None, event_time_ms=2000)
        decision = eng.confirm(a.case_id, now_ms=3000)
        self.assertEqual(decision.winner.op, "DELETE")
        self.assertEqual(eng.effects[0]["op"], "DELETE")
        self.assertEqual(decision.ranked[0].candidate.op, "DELETE")

    def test_internal_window_groups_same_key_and_due_confirmation(self):
        eng = make_engine(delay=10_000)
        a = eng.submit_write("biz-1", "w-a", "write-cluster-a", "UPSERT", {"v": 1}, now_ms=1000)
        b = eng.submit_write("biz-1", "w-b", "write-cluster-b", "UPSERT", {"v": 2}, now_ms=1500)
        other = eng.submit_write("biz-2", "w-c", "write-cluster-a", "UPSERT", {"v": 3}, now_ms=1000)
        self.assertEqual(a.case_id, b.case_id)
        self.assertNotEqual(a.case_id, other.case_id)
        self.assertEqual(eng.due_cases(now_ms=10_999), [])
        due = eng.due_cases(now_ms=11_000)
        self.assertEqual(sorted(due), sorted([a.case_id, other.case_id]))
        decisions = eng.confirm_due(now_ms=11_000)
        self.assertEqual(len(decisions), 2)
        self.assertEqual(eng.due_cases(now_ms=12_000), [])

    def test_same_write_id_with_different_payload_is_rejected(self):
        eng = make_engine()
        eng.submit_write("biz-1", "w-a", "write-cluster-a", "UPSERT", {"v": 1})
        with self.assertRaises(DuplicateWriteIdError):
            eng.submit_write("biz-1", "w-a", "write-cluster-a", "UPSERT", {"v": 2})
        with self.assertRaises(DuplicateWriteIdError):
            eng.submit_write("biz-1", "w-a", "write-cluster-b", "DELETE", None)

    def test_unknown_case_raises_not_found(self):
        eng = make_engine()
        with self.assertRaises(CaseNotFoundError):
            eng.confirm("missing-case")
        with self.assertRaises(CaseNotFoundError):
            eng.case_status("missing-case")

    def test_confirmation_delay_is_bounded_by_ten_seconds(self):
        with self.assertRaises(ValueError):
            ConflictArbitrationEngine(confirmation_delay_ms=10_001)
        with self.assertRaises(ValueError):
            ConflictArbitrationEngine(confirmation_delay_ms=0)


if __name__ == "__main__":
    unittest.main()
