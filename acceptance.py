"""Compatibility entry point for environments that call ``acceptance.py``."""

from run_acceptance import main


if __name__ == "__main__":
    raise SystemExit(main())
