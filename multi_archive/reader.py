"""Backward-compatible archive verification and extraction entry points."""

from .archiver import extract_archive, verify_archive
from .container import read_archive

__all__ = ["extract_archive", "read_archive", "verify_archive"]
