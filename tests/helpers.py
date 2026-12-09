from __future__ import annotations

import shutil
import tempfile
from pathlib import Path


def test_dir(prefix: str) -> Path:
    root = Path.cwd() / "artifacts" / "test-tmp"
    root.mkdir(parents=True, exist_ok=True)
    path = Path(tempfile.mkdtemp(prefix=prefix, dir=root))
    return path


def cleanup(path: Path) -> None:
    shutil.rmtree(path, ignore_errors=True)
