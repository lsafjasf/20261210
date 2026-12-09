from __future__ import annotations

import unittest

from sharedstate.contract import (
    ActiveView,
    GenerationView,
    check_compatibility,
    semantic_key,
)


class ContractTests(unittest.TestCase):
    def test_semantic_key_is_sensitive_to_version_and_contract(self) -> None:
        base = semantic_key("1.4.2")
        self.assertNotEqual(base, semantic_key("1.4.3"))
        alternate = tuple(
            sorted(
                {
                    "checksum": "sha256",
                    "key_encoding": "utf-8",
                    "ledger": "read-write",
                }.items()
            )
        )
        self.assertNotEqual(base, semantic_key("1.4.2", alternate))

    def test_compatibility_accepts_same_semantics_across_epochs(self) -> None:
        key = semantic_key("1.4.2")
        result = check_compatibility(
            ActiveView(1, "1.4.2", key),
            GenerationView(1, "1.4.2", key),
            GenerationView(2, "1.4.2", key),
        )
        self.assertTrue(result.ok)
        self.assertTrue(all(result.checks.values()))

    def test_compatibility_rejects_semantic_mismatch(self) -> None:
        active_key = semantic_key("1.4.2")
        new_key = semantic_key("9.9.9")
        result = check_compatibility(
            ActiveView(1, "1.4.2", active_key),
            GenerationView(1, "1.4.2", active_key),
            GenerationView(2, "9.9.9", new_key),
        )
        self.assertFalse(result.ok)
        self.assertFalse(result.checks["new_matches_active_semantic"])
        self.assertFalse(result.checks["old_new_semantic_equal"])

    def test_compatibility_rejects_stale_old_epoch(self) -> None:
        key = semantic_key("1.4.2")
        result = check_compatibility(
            ActiveView(2, "1.4.2", key),
            GenerationView(1, "1.4.2", key),
            GenerationView(2, "1.4.2", key),
        )
        self.assertFalse(result.ok)
        self.assertFalse(result.checks["old_is_active_epoch"])
