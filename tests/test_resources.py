from __future__ import annotations

import os
from unittest import mock

from compaction import CompactionConfig
from compaction.errors import MemoryBudgetError
from compaction.resources import ResourceGovernor

import unittest


class ResourceTests(unittest.TestCase):
    def test_default_budget_matches_requirement(self) -> None:
        config = CompactionConfig()
        self.assertEqual(config.memory_limit_bytes, 512 * 1024 * 1024)
        self.assertEqual(config.recovery_budget_seconds, 600)
        self.assertEqual(
            config.max_workers, max(1, (os.cpu_count() or 2) // 2)
        )

    def test_explicit_parallelism_cannot_exceed_half_the_machine(self) -> None:
        config = CompactionConfig(max_workers=10_000)
        self.assertEqual(
            config.max_workers, max(1, (os.cpu_count() or 1) // 2)
        )

    def test_memory_pressure_halves_workers_and_never_recovers_pressure(self) -> None:
        config = CompactionConfig(
            max_workers=8, memory_limit_bytes=512 * 1024 * 1024
        )
        governor = ResourceGovernor(config)
        with mock.patch(
            "compaction.resources.current_rss_bytes",
            side_effect=[100 * 1024 * 1024, 400 * 1024 * 1024, 200 * 1024 * 1024],
        ):
            governor.sample()
            self.assertEqual(governor.effective_workers, config.max_workers)
            governor.sample()
            self.assertEqual(
                governor.effective_workers, max(1, config.max_workers // 2)
            )
            governor.sample()
            self.assertEqual(
                governor.effective_workers, max(1, config.max_workers // 2)
            )

    def test_hard_memory_limit_is_enforced(self) -> None:
        config = CompactionConfig(memory_limit_bytes=64 * 1024 * 1024)
        governor = ResourceGovernor(config)
        with mock.patch(
            "compaction.resources.current_rss_bytes",
            return_value=80 * 1024 * 1024,
        ):
            with self.assertRaises(MemoryBudgetError):
                governor.check()

    def test_too_small_part_target_is_rejected(self) -> None:
        with self.assertRaises(ValueError):
            CompactionConfig(part_target_bytes=1024)


if __name__ == "__main__":
    unittest.main()
