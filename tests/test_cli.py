"""End-to-end CLI smoke tests."""

import io
import os
import tempfile
import unittest
from contextlib import redirect_stderr
from unittest.mock import patch

from archnav.cli import main


class CliTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.archive = os.path.join(self.tmp.name, "cli.bin")
        self.payload = os.path.join(self.tmp.name, "p.bin")
        with open(self.payload, "wb") as fh:
            fh.write(b"payload-bytes" * 100)

    def tearDown(self):
        self.tmp.cleanup()

    def _run(self, *argv):
        out_binary = io.BytesIO()
        err = io.StringIO()

        class FakeStdout:
            def __init__(self, binary):
                self.buffer = binary

            def write(self, text):
                self.buffer.write(text.encode())

            def flush(self):
                pass

        fake_stdout = FakeStdout(out_binary)
        with patch("sys.stdout", fake_stdout), redirect_stderr(err):
            code = main(list(argv))
        return code, out_binary.getvalue(), err.getvalue()

    def test_create_list_read_verify_rebuild(self):
        code, out, _ = self._run(
            "create", self.archive, f"item={self.payload}"
        )
        self.assertEqual(code, 0)
        self.assertTrue(os.path.exists(self.archive))

        code, out, _ = self._run("list", self.archive)
        self.assertEqual(code, 0)
        self.assertIn(b"mode=tail", out)
        self.assertIn(b"item", out)

        code, out, _ = self._run("read", self.archive, "item")
        self.assertEqual(code, 0)
        self.assertEqual(out, b"payload-bytes" * 100)

        code, out, _ = self._run("verify", self.archive)
        self.assertEqual(code, 0)
        self.assertIn(b"all entries verified", out)

        code, out, _ = self._run("rebuild", self.archive)
        self.assertEqual(code, 0)
        self.assertTrue(os.path.exists(self.archive + ".tail.idx"))

    def test_list_force_local_on_unfinalized_archive(self):
        code, _, _ = self._run(
            "create", self.archive, f"item={self.payload}", "--no-index"
        )
        self.assertEqual(code, 0)
        code, out, _ = self._run("list", self.archive, "--local")
        self.assertEqual(code, 0)
        self.assertIn(b"mode=local", out)


if __name__ == "__main__":
    unittest.main()
