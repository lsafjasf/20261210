import os
import random
import tempfile
import unittest

from multi_archive.archiver import (
    ArchiveTask,
    extract_archive,
    run_archive_task,
    verify_archive,
)
from multi_archive.policy import QuotaConfig


class FuzzRoundtripTests(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="mla-fuzz-")
        self.rng = random.Random(20261210)

    def _build_tree(self, file_count, max_file_bytes):
        source = os.path.join(self.root, f"tree-{file_count}-{max_file_bytes}")
        os.makedirs(source, exist_ok=True)
        for index in range(file_count):
            sub = os.path.join(source, f"dir-{index % 3}")
            os.makedirs(sub, exist_ok=True)
            path = os.path.join(sub, f"entry-{index}.bin")
            size = self.rng.randint(0, max_file_bytes)
            with open(path, "wb") as stream:
                stream.write(bytes(self.rng.randrange(256) for _ in range(size)))
        return source

    def test_random_trees_chunks_and_depths(self):
        for iteration in range(8):
            source = self._build_tree(self.rng.randint(1, 6),
                                      self.rng.choice([1, 512, 4096, 20000]))
            chunk = self.rng.choice([64, 256, 1024, 8192])
            depth = self.rng.randint(1, 4)
            output = os.path.join(self.root, f"fuzz-{iteration}.mla")
            config = QuotaConfig(chunk_size=chunk, max_depth=8)
            result = run_archive_task(
                ArchiveTask(f"fuzz-{iteration}", source, output, depth, config))
            self.assertTrue(result["succeeded"])
            verify_archive(output, expected_depth=depth)
            destination = os.path.join(self.root, f"restore-{iteration}")
            extract_archive(output, destination)
            for base, _dirs, files in os.walk(source):
                for name in files:
                    original = os.path.join(base, name)
                    rel = os.path.relpath(original, source)
                    restored = os.path.join(destination, rel)
                    with open(original, "rb") as left, open(restored, "rb") as right:
                        self.assertEqual(left.read(), right.read())

    def test_random_depth_violations_always_terminate(self):
        source = self._build_tree(3, 4096)
        for iteration in range(6):
            limit = self.rng.randint(1, 3)
            depth = limit + self.rng.randint(1, 4)
            output = os.path.join(self.root, f"depth-fail-{iteration}.mla")
            config = QuotaConfig(max_depth=limit)
            result = run_archive_task(
                ArchiveTask(f"depth-fail-{iteration}", source, output,
                            depth, config))
            self.assertEqual(result["status"], "terminated")
            self.assertEqual(result["error"]["metric"], "nesting_depth")
            self.assertFalse(os.path.exists(output))


if __name__ == "__main__":
    unittest.main()
