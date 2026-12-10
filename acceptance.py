#!/usr/bin/env python3
"""Root entry point for the rpath acceptance suite."""

from pathlib import Path
import runpy


if __name__ == "__main__":
    script = Path(__file__).resolve().parent / "scripts" / "acceptance.py"
    runpy.run_path(str(script), run_name="__main__")
