"""Temporary-directory helper that honors ``FAILVIS_TMPDIR``.

The default system temp location can be a small tmpfs; tests and benchmarks
redirect working data to ``FAILVIS_TMPDIR`` when it is set.
"""

from __future__ import annotations

import os
import tempfile


def temp_root() -> str | None:
    root = os.environ.get("FAILVIS_TMPDIR")
    if root:
        os.makedirs(root, exist_ok=True)
        return root
    return None


def make_temp_dir(prefix: str) -> str:
    return tempfile.mkdtemp(prefix=prefix, dir=temp_root())
