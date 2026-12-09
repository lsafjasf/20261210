"""Temp-space budget enforcement and sidecar rebuild tests."""

import os
import tempfile
import unittest

from archnav import ArchiveReader, ArchiveWriter
from archnav.budget import TempBudget, TempBudgetExceeded


class BudgetTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.tmp.name, "arc.bin")
        self.entries = [(f"entry-{i:04d}", os.urandom(2048)) for i in range(60)]
        with ArchiveWriter(self.path) as writer:
            for name, data in self.entries:
                writer.append(name, data)
            writer.finalize()
        self.archive_size = os.path.getsize(self.path)

    def tearDown(self):
        self.tmp.cleanup()

    def test_budget_reserve_and_release(self):
        budget = TempBudget(100)
        budget.reserve(40)
        self.assertEqual(budget.used, 40)
        budget.reserve(60)
        self.assertEqual(budget.peak, 100)
        with self.assertRaises(TempBudgetExceeded):
            budget.reserve(1)
        budget.release(30)
        self.assertEqual(budget.remaining, 30)

    def test_default_budget_is_ten_percent_of_archive(self):
        budget = TempBudget.for_archive(self.archive_size, 0.10)
        self.assertLessEqual(budget.limit, self.archive_size * 0.10 + 1)

    def test_rebuild_sidecar_stays_within_budget(self):
        sidecar = os.path.join(self.tmp.name, "rebuilt.idx")
        with ArchiveReader(self.path, temp_max_fraction=0.10) as reader:
            report = reader.build_view(force_local=True)
            out = reader.rebuild_tail_index(report, sidecar)
        self.assertTrue(os.path.exists(out))
        sidecar_size = os.path.getsize(out)
        self.assertLessEqual(sidecar_size, self.archive_size * 0.10)
        self.assertLessEqual(report.temp_bytes_peak, self.archive_size * 0.10)
        self.assertTrue(report.tail_index_rebuilt)

    def test_tight_budget_aborts_cleanly_without_leftover_file(self):
        sidecar = os.path.join(self.tmp.name, "tiny.idx")
        with ArchiveReader(self.path, temp_max_fraction=0.0001) as reader:
            report = reader.build_view(force_local=True)
            with self.assertRaises(TempBudgetExceeded):
                reader.rebuild_tail_index(report, sidecar)
        self.assertFalse(os.path.exists(sidecar))

    def test_scan_itself_uses_no_accumulated_temp_space(self):
        with ArchiveReader(self.path) as reader:
            report = reader.build_view(force_local=True)
        # Streaming scan holds only bounded buffers, never per-entry spills.
        self.assertEqual(report.temp_bytes_peak, 0)


if __name__ == "__main__":
    unittest.main()
