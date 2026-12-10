import os
import tempfile
import unittest

from multi_archive.archiver import verify_archive
from multi_archive.policy import QuotaConfig
from multi_archive.scheduler import ArchiveScheduler


class IsolatedRunnerTests(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="mla-runner-")
        self.source = os.path.join(self.root, "source")
        os.makedirs(self.source)
        self.temp_root = os.path.join(self.root, "temp")
        os.makedirs(self.temp_root)
        for index in range(3):
            with open(os.path.join(self.source, f"file-{index}.bin"), "wb") as stream:
                stream.write(os.urandom(20 * 1024))

    def _spec(self, task_id, depth=1, **overrides):
        config = (QuotaConfig(**overrides).to_dict()
                  if overrides else QuotaConfig().to_dict())
        return {
            "task_id": task_id,
            "source": self.source,
            "output_path": os.path.join(self.root, f"{task_id}.mla"),
            "depth": depth,
            "config": config,
            "temp_root": self.temp_root,
        }

    def test_isolated_worker_succeeds_and_reports_memory(self):
        report = ArchiveScheduler().run_one(self._spec("worker-ok", depth=2))
        self.assertTrue(report["succeeded"])
        self.assertEqual(report["returncode"], 0)
        self.assertGreater(report["memory_peak_bytes"], 0)
        self.assertLessEqual(report["memory_peak_bytes"],
                             512 * 1024 * 1024)
        verify_archive(report["result"]["output_path"], expected_depth=2)

    def test_isolated_worker_reports_quota_termination(self):
        report = ArchiveScheduler().run_one(
            self._spec("worker-bad", depth=4, max_depth=2))
        self.assertFalse(report["succeeded"])
        self.assertTrue(report["controlled_termination"])
        self.assertEqual(report["result"]["error"]["metric"],
                         "nesting_depth")
        self.assertFalse(os.path.exists(report["result"].get("output_path", "")))

    def test_scheduler_runs_batch_without_shared_state(self):
        specs = [self._spec(f"batch-{index}", depth=1 + index % 3)
                 for index in range(6)]
        reports = ArchiveScheduler().run_batch(specs)
        self.assertEqual(len(reports), len(specs))
        self.assertTrue(all(report["succeeded"] for report in reports))
        self.assertEqual(os.listdir(self.temp_root), [])
        for report in reports:
            self.assertTrue(os.path.exists(report["result"]["output_path"]))


if __name__ == "__main__":
    unittest.main()
