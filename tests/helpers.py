import tempfile
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
TEST_TMP = REPO_ROOT / ".tmp" / "test-tmp"
TEST_TMP.mkdir(parents=True, exist_ok=True)


def temporary_directory() -> tempfile.TemporaryDirectory[str]:
    return tempfile.TemporaryDirectory(dir=TEST_TMP)
