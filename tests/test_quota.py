import os
import tempfile
import threading
import unittest

from multi_archive.archiver import ArchiveTask, run_archive_task
from multi_archive.policy import QuotaConfig


class QuotaMatrixTests(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="mla-quota-")
        self.source = os.path.join(self.root, "source")
        os.makedirs(self.source)
        self.temp_root = os.path.join(self.root, "temp")
        os.makedirs(self.temp_root)
        with open(os.path.join(self.source, "payload.bin"), "wb") as stream:
            stream.write(os.urandom(96 * 1024))
        self.output = os.path.join(self.root, "out.mla")

    def _run(self, config, depth=1, staging=False, cancel_event=None):
        task = ArchiveTask("quota", self.source, self.output, depth,
                           config=config, temp_root=self.temp_root)
        return run_archive_task(task, use_staging_temp=staging,
                                cancel_event=cancel_event)

    def test_invalid_config_rejected(self):
        with self.assertRaises(ValueError):
            QuotaConfig(chunk_size=0).validate()
        with self.assertRaises(ValueError):
            QuotaConfig(temp_ratio=1.5).validate()
        with self.assertRaises(ValueError):
            QuotaConfig.from_dict({"unknown_key": 1})

    def test_depth_overflow_terminates_and_cleans(self):
        result = self._run(QuotaConfig(max_depth=2), depth=5)
        self.assertEqual(result["status"], "terminated")
        self.assertEqual(result["error"]["metric"], "nesting_depth")
        self.assertFalse(os.path.exists(self.output))
        self.assertEqual(os.listdir(self.temp_root), [])

    def test_cumulative_output_overflow_terminates(self):
        result = self._run(QuotaConfig(max_output_bytes=512))
        self.assertEqual(result["status"], "terminated")
        self.assertEqual(result["error"]["metric"], "cumulative_output_bytes")
        self.assertFalse(os.path.exists(self.output))

    def test_temp_ratio_overflow_in_staging_mode_terminates(self):
        config = QuotaConfig(temp_ratio=0.001)
        result = self._run(config, staging=True)
        self.assertEqual(result["status"], "terminated")
        self.assertEqual(result["error"]["metric"], "temp_bytes")
        self.assertEqual(os.listdir(self.temp_root), [])
        self.assertFalse(os.path.exists(self.output))

    def test_temp_monitor_enforces_explicit_ceiling(self):
        config = QuotaConfig(max_temp_bytes=1024, temp_ratio=0.9)
        result = self._run(config, staging=True)
        self.assertEqual(result["status"], "terminated")
        self.assertEqual(result["error"]["metric"], "temp_bytes")
        self.assertLessEqual(result["error"]["limit"], 1024)

    def test_memory_limit_terminates_oversized_runtime(self):
        config = QuotaConfig(memory_limit_bytes=2 * 1024 * 1024,
                             poll_interval_seconds=0.001)
        result = self._run(config)
        self.assertEqual(result["status"], "terminated")
        self.assertEqual(result["error"]["type"], "MemoryLimitError")
        self.assertFalse(os.path.exists(self.output))

    def test_cancellation_is_reported_and_output_removed(self):
        event = threading.Event()
        event.set()
        result = self._run(QuotaConfig(), depth=2, cancel_event=event)
        self.assertEqual(result["status"], "terminated")
        self.assertFalse(os.path.exists(self.output))


if __name__ == "__main__":
    unittest.main()
