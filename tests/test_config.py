from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from crossdb_migrate.config import ManifestError, load_manifest


ROOT = Path(__file__).resolve().parents[1]
EXAMPLE = ROOT / "examples" / "migration.json"


class ConfigTests(unittest.TestCase):
    def test_example_manifest_loads(self) -> None:
        manifest = load_manifest(EXAMPLE)
        self.assertEqual(manifest.source.engine, "mysql")
        self.assertEqual(manifest.target.engine, "postgresql")
        self.assertAlmostEqual(manifest.storage.ratio, 0.25)
        self.assertEqual(manifest.limits.read_p99_limit_ms, 150)

    def test_string_boolean_is_rejected(self) -> None:
        raw = json.loads(EXAMPLE.read_text(encoding="utf-8"))
        raw["schema"]["fields"][0]["nullable"] = "false"
        with tempfile.NamedTemporaryFile(
            mode="w",
            suffix=".json",
            dir=ROOT,
            delete=False,
            encoding="utf-8",
        ) as handle:
            path = Path(handle.name)
            json.dump(raw, handle)
        try:
            with self.assertRaises(ManifestError):
                load_manifest(path)
        finally:
            path.unlink()

    def test_string_precision_is_rejected(self) -> None:
        raw = json.loads(EXAMPLE.read_text(encoding="utf-8"))
        raw["schema"]["fields"][1]["precision"] = "18"
        with tempfile.NamedTemporaryFile(
            mode="w",
            suffix=".json",
            dir=ROOT,
            delete=False,
            encoding="utf-8",
        ) as handle:
            path = Path(handle.name)
            json.dump(raw, handle)
        try:
            with self.assertRaises(ManifestError):
                load_manifest(path)
        finally:
            path.unlink()


if __name__ == "__main__":
    unittest.main()
