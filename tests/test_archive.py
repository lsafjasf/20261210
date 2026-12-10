import json
import os
import subprocess
import sys
import tempfile
import unittest

from multi_archive.archiver import (
    ArchiveTask,
    extract_archive,
    run_archive_task,
    verify_archive,
)
from multi_archive.container import (
    MAGIC,
    MARKER_ENTRY,
    MARKER_MANIFEST,
    encode_frame,
    is_safe_arcname,
)
from multi_archive.errors import CorruptArchiveError, UnsafePathError
from multi_archive.policy import QuotaConfig


class ArchiveRoundtripTests(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="mla-test-")
        self.source = os.path.join(self.root, "source")
        os.makedirs(os.path.join(self.source, "docs"))
        self.files = {
            "data.bin": bytes(range(256)) * 40,
            "docs/note.txt": "multi-level archive\n" * 30,
            "empty.dat": b"",
        }
        for name, content in self.files.items():
            path = os.path.join(self.source, name)
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "wb") as stream:
                stream.write(content.encode("utf-8")
                             if isinstance(content, str) else content)

    def _archive(self, depth=1, config=None, output="out.mla", **kwargs):
        output_path = os.path.join(self.root, output)
        task = ArchiveTask("unit", self.source, output_path, depth,
                           config=config or QuotaConfig(), **kwargs)
        return run_archive_task(task), output_path

    def test_leveled_archive_roundtrip_and_verification(self):
        for depth in (1, 2, 4):
            result, path = self._archive(depth=depth)
            self.assertTrue(result["succeeded"])
            report = verify_archive(path, expected_depth=depth)
            self.assertEqual(report["entries"], len(self.files))
            destination = os.path.join(self.root, f"restore-{depth}")
            names = extract_archive(path, destination)
            self.assertEqual(sorted(names), sorted(self.files))
            for name, content in self.files.items():
                with open(os.path.join(destination, name), "rb") as stream:
                    expected = (content.encode("utf-8")
                                if isinstance(content, str) else content)
                    self.assertEqual(stream.read(), expected)

    def test_corrupted_frame_is_rejected(self):
        _result, path = self._archive(depth=2)
        with open(path, "r+b") as stream:
            stream.seek(-32, os.SEEK_END)
            stream.write(b"\xff" * 32)
        with self.assertRaises(CorruptArchiveError):
            verify_archive(path)

    def test_unsafe_arcname_rejected(self):
        self.assertTrue(is_safe_arcname("docs/note.txt"))
        self.assertFalse(is_safe_arcname("../escape.txt"))
        self.assertFalse(is_safe_arcname("/etc/passwd"))
        malicious = os.path.join(self.root, "malicious.mla")
        manifest = {"format": "MLA", "version": 1, "task_id": "evil",
                    "config": QuotaConfig().to_dict(), "source_bytes": 0,
                    "metadata": {"levels": 1, "source_file_count": 1,
                                 "temp_limit_bytes": 0}}
        with open(malicious, "wb") as stream:
            stream.write(MAGIC)
            stream.write(encode_frame(MARKER_MANIFEST, manifest))
            stream.write(encode_frame(MARKER_ENTRY,
                                      {"name": "../escape.txt", "mode": 420}))
        with self.assertRaises(UnsafePathError):
            verify_archive(malicious)

    def test_cli_archive_and_verify_json(self):
        output = os.path.join(self.root, "cli.mla")
        cmd = [sys.executable, "-m", "multi_archive.cli", "archive",
               self.source, output, "--depth", "2", "--json"]
        completed = subprocess.run(cmd, capture_output=True, text=True,
                                   check=False)
        self.assertEqual(completed.returncode, 0, completed.stderr)
        payload = json.loads(completed.stdout)
        self.assertTrue(payload["succeeded"])
        verify_cmd = [sys.executable, "-m", "multi_archive.cli", "verify",
                      output, "--depth", "2", "--json"]
        verified = subprocess.run(verify_cmd, capture_output=True, text=True,
                                  check=False)
        self.assertEqual(verified.returncode, 0)
        self.assertTrue(json.loads(verified.stdout)["ok"])

    def test_cli_depth_quota_returns_terminated_code(self):
        output = os.path.join(self.root, "quota.mla")
        cmd = [sys.executable, "-m", "multi_archive.cli", "archive",
               self.source, output, "--depth", "4", "--max-depth", "2",
               "--json"]
        completed = subprocess.run(cmd, capture_output=True, text=True,
                                   check=False)
        self.assertEqual(completed.returncode, 3)
        payload = json.loads(completed.stdout)
        self.assertEqual(payload["error"]["metric"], "nesting_depth")
        self.assertFalse(os.path.exists(output))


if __name__ == "__main__":
    unittest.main()
