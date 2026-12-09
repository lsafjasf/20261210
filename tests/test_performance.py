"""Recovery performance SLO tests.

Claims exercised here:

* recovery finishes well inside the 5-minute window;
* local-navigation throughput stays at or above 50% of the verified
  tail-index baseline (both paths read and checksum every byte);
* the healthy-entry read success rate is 100%.

Timings use generous multipliers so the suite stays deterministic on slow or
loaded CI machines while still catching a real performance regression.
"""

import os
import tempfile
import time
import unittest

from archnav import ArchiveReader, ArchiveWriter

ARCHIVE_BYTES = 24 * 1024 * 1024  # 24 MiB
ENTRY_BYTES = 64 * 1024
RECOVERY_TIME_BUDGET_SECONDS = 300.0
MIN_THROUGHPUT_RATIO = 0.50


class PerformanceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        cls.path = os.path.join(cls.tmp.name, "perf.bin")
        count = ARCHIVE_BYTES // ENTRY_BYTES
        with ArchiveWriter(cls.path) as writer:
            for i in range(count):
                writer.append(f"perf-{i:05d}", os.urandom(ENTRY_BYTES))
            writer.finalize()
        cls.entry_count = count

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def _measured_view(self, force_local: bool):
        with ArchiveReader(self.path) as reader:
            report = reader.build_view(force_local=force_local)
            started = time.perf_counter()
            for view in report.healthy_entries:
                reader.read_entry(view)
            read_elapsed = time.perf_counter() - started
        return report, read_elapsed

    def test_recovery_time_within_five_minutes(self):
        with ArchiveReader(self.path) as reader:
            report = reader.build_view(force_local=True)
        self.assertLess(
            report.elapsed_seconds, RECOVERY_TIME_BUDGET_SECONDS
        )
        self.assertEqual(report.healthy_count, self.entry_count)

    def test_local_throughput_at_least_half_of_baseline(self):
        baseline, baseline_read = self._measured_view(force_local=False)
        recovery, recovery_read = self._measured_view(force_local=True)
        self.assertEqual(baseline.healthy_count, self.entry_count)
        self.assertEqual(recovery.healthy_count, self.entry_count)
        baseline_total = baseline.elapsed_seconds + baseline_read
        recovery_total = recovery.elapsed_seconds + recovery_read
        baseline_bps = self._archive_bytes() / baseline_total
        recovery_bps = self._archive_bytes() / recovery_total
        self.assertGreaterEqual(
            recovery_bps / baseline_bps, MIN_THROUGHPUT_RATIO
        )

    def test_healthy_read_success_rate_is_100_percent(self):
        with ArchiveReader(self.path) as reader:
            report = reader.build_view(force_local=True)
            successes = 0
            for view in report.healthy_entries:
                name, data = reader.read_entry(view)
                self.assertEqual(name, view.name)
                self.assertEqual(len(data), view.data_len)
                successes += 1
        self.assertEqual(successes, self.entry_count)
        self.assertEqual(successes / self.entry_count, 1.0)

    def _archive_bytes(self) -> int:
        return os.path.getsize(self.path)


if __name__ == "__main__":
    unittest.main()
