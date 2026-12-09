"""Shared benchmark dataset and store construction helpers."""

from __future__ import annotations

import os
import shutil

from versionstore import Store

KEY_COUNT = 50_000
VERSIONS_PER_KEY = 4


def key_bytes(index: int) -> bytes:
    return b"key-%08d" % index


def build_store(directory: str, memtable_entries: int = 20_000,
                compaction_threshold: int = 4, compact: bool = False) -> Store:
    """Create a multi-layer store with several versions per key."""
    shutil.rmtree(directory, ignore_errors=True)
    os.makedirs(directory, exist_ok=True)
    store = Store(directory, memtable_entries=memtable_entries,
                  compaction_threshold=compaction_threshold, auto_compact=False)
    for version in range(VERSIONS_PER_KEY):
        for index in range(KEY_COUNT):
            store.put(key_bytes(index), b"v%02d-%08d" % (version, index))
        store.flush()
    if compact:
        store.compact()
        store.flush()
    return store


def expected_value(index: int) -> bytes:
    return b"v%02d-%08d" % (VERSIONS_PER_KEY - 1, index)
