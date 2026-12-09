import threading
import unittest

from arbitration import ConflictArbitrationEngine


class ConcurrencyTests(unittest.TestCase):
    def test_same_write_id_concurrent_retries_admit_once_and_apply_once(self):
        eng = ConflictArbitrationEngine()
        results = []
        errors = []

        def submit():
            try:
                results.append(eng.submit_write("biz-1", "w-a", "write-cluster-a", "UPSERT", {"v": 1}))
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        threads = [threading.Thread(target=submit) for _ in range(32)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertFalse(errors)
        self.assertEqual(sum(1 for r in results if not r.duplicate), 1)
        self.assertEqual(sum(1 for r in results if r.duplicate), 31)
        case_id = results[0].case_id
        self.assertTrue(all(r.case_id == case_id for r in results))

        confirm_results = []

        def confirm():
            confirm_results.append(eng.confirm(case_id, now_ms=100))

        threads = [threading.Thread(target=confirm) for _ in range(16)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        hashes = {d.decision_hash for d in confirm_results}
        self.assertEqual(len(hashes), 1)
        self.assertEqual(len(eng.effects), 1)

    def test_many_distinct_conflict_pairs_resolve_without_duplicate_effects(self):
        eng = ConflictArbitrationEngine()
        pairs = 200

        def work(i):
            key = f"biz-{i}"
            eng.submit_write(key, f"w-a-{i}", "write-cluster-a", "UPSERT", {"v": i}, event_time_ms=1000 + i)
            eng.submit_write(key, f"w-b-{i}", "write-cluster-b", "UPSERT", {"v": i}, event_time_ms=2000 + i)
            eng.confirm(ConflictArbitrationEngine.case_id_for(key, 0), now_ms=5000 + i)

        threads = [threading.Thread(target=work, args=(i,)) for i in range(pairs)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        stats = eng.stats()
        self.assertEqual(stats["confirmed_cases"], pairs)
        self.assertEqual(stats["applied_effects"], pairs)
        effect_ids = [e["effect_id"] for e in eng.effects]
        self.assertEqual(len(effect_ids), len(set(effect_ids)))
        for e in eng.effects:
            self.assertTrue(e["winner_write_id"].startswith("w-b-"))


if __name__ == "__main__":
    unittest.main()
