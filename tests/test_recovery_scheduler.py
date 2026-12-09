import os
import tempfile
import time
import unittest

from arbitration import ConflictArbitrationEngine
from arbitration.ledger import JsonlLedger, recover_engine
from arbitration.scheduler import ConfirmationScheduler


class RecoveryAndSchedulerTests(unittest.TestCase):
    def test_jsonl_ledger_recovers_decision_and_effect_once(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "ledger.jsonl")
            ledger = JsonlLedger(path)
            eng = ConflictArbitrationEngine(ledger=ledger)
            eng.submit_write("biz-1", "w-a", "write-cluster-a", "UPSERT", {"v": 1}, event_time_ms=1000)
            eng.submit_write("biz-1", "w-b", "write-cluster-b", "UPSERT", {"v": 2}, event_time_ms=2000)
            case_id = ConflictArbitrationEngine.case_id_for("biz-1", 0)
            original = eng.confirm(case_id, now_ms=5000)
            self.assertEqual(len(eng.effects), 1)

            recovered = ConflictArbitrationEngine()
            stats = recover_engine(recovered, JsonlLedger(path))
            self.assertEqual(stats["restored_decisions"], 1)
            self.assertEqual(stats["restored_effects"], 1)
            self.assertEqual(len(recovered.effects), 0)
            restored = recovered.get_decision(case_id)
            self.assertEqual(restored.decision_hash, original.decision_hash)
            self.assertEqual(restored.winner.write_id, "w-b")
            self.assertEqual(restored.confirmed_at_ms, 5000)

            again = recovered.confirm(case_id, now_ms=9999)
            self.assertEqual(again.decision_hash, original.decision_hash)
            self.assertEqual(len(recovered.effects), 0)

    def test_recovery_complements_missing_effect_record_once(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "ledger.jsonl")
            ledger = JsonlLedger(path)
            eng = ConflictArbitrationEngine(ledger=ledger)
            eng.submit_write("biz-1", "w-a", "write-cluster-a", "UPSERT", {"v": 1})
            case_id = ConflictArbitrationEngine.case_id_for("biz-1", 0)
            eng.confirm(case_id, now_ms=100)
            with open(path, encoding="utf-8") as handle:
                lines = handle.read().splitlines()
            self.assertEqual(len(lines), 2)
            with open(path, "w", encoding="utf-8") as handle:
                handle.write(lines[0] + "\n")

            recovered = ConflictArbitrationEngine()
            stats = recover_engine(recovered, JsonlLedger(path))
            self.assertEqual(stats["completed_effects"], 1)
            self.assertEqual(len(recovered.effects), 1)
            stats2 = recover_engine(recovered, JsonlLedger(path))
            self.assertEqual(len(recovered.effects), 1)

    def test_worker_confirms_at_deadline_within_ten_seconds(self):
        now = [0]
        eng = ConflictArbitrationEngine(confirmation_delay_ms=10_000, clock=lambda: now[0])
        eng.submit_write("biz-1", "w-a", "write-cluster-a", "UPSERT", {"v": 1})
        eng.submit_write("biz-2", "w-b", "write-cluster-b", "UPSERT", {"v": 2})
        scheduler = ConfirmationScheduler(eng, clock=lambda: now[0])
        now[0] = 9_999
        self.assertEqual(scheduler.run_once(), [])
        now[0] = 10_000
        decisions = scheduler.run_once()
        self.assertEqual(len(decisions), 2)
        for d in decisions:
            self.assertLessEqual(d.confirmed_at_ms - 0, 10_000)
        self.assertEqual(scheduler.run_once(), [])

    def test_background_thread_confirms_real_time_case(self):
        eng = ConflictArbitrationEngine(confirmation_delay_ms=50)
        eng.submit_write("biz-rt", "w-a", "write-cluster-a", "UPSERT", {"v": 1})
        scheduler = ConfirmationScheduler(eng, poll_interval_s=0.01)
        scheduler.start()
        try:
            deadline = time.time() + 5
            while time.time() < deadline and eng.stats()["confirmed_cases"] == 0:
                time.sleep(0.01)
            self.assertEqual(eng.stats()["confirmed_cases"], 1)
        finally:
            scheduler.stop()


if __name__ == "__main__":
    unittest.main()
