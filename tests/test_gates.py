from __future__ import annotations

import unittest

from crossdb_migrate import (
    MigrationLimits,
    ReadLatencyGate,
    ShadowGate,
    StorageGate,
)
from crossdb_migrate.models import StorageEstimate


class StorageGateTests(unittest.TestCase):
    def test_thirty_percent_boundary_passes(self) -> None:
        gate = StorageGate(MigrationLimits())
        report = gate.evaluate(StorageEstimate(1000, 300))
        self.assertTrue(report.passed)
        self.assertAlmostEqual(report.details["ratio"], 0.3)

    def test_over_thirty_percent_fails(self) -> None:
        gate = StorageGate(MigrationLimits())
        report = gate.evaluate(StorageEstimate(1000, 301))
        self.assertFalse(report.passed)


class ShadowGateTests(unittest.TestCase):
    def test_zero_mismatch_and_enough_samples_pass(self) -> None:
        report = ShadowGate(MigrationLimits()).evaluate(
            compared=100, mismatches=0, errors=0, dropped=0
        )
        self.assertTrue(report.passed)

    def test_any_semantic_mismatch_fails(self) -> None:
        report = ShadowGate(MigrationLimits()).evaluate(
            compared=1000, mismatches=1, errors=0, dropped=0
        )
        self.assertFalse(report.passed)
        self.assertIn("mismatch", report.message)

    def test_dropped_sample_is_not_silently_accepted(self) -> None:
        report = ShadowGate(MigrationLimits()).evaluate(
            compared=100, mismatches=0, errors=0, dropped=1
        )
        self.assertFalse(report.passed)


class ReadLatencyGateTests(unittest.TestCase):
    def test_p99_limit_is_enforced(self) -> None:
        gate = ReadLatencyGate(MigrationLimits())
        for _ in range(989):
            gate.observe(10.0)
        for _ in range(11):
            gate.observe(150.0)
        report = gate.evaluate()
        self.assertTrue(report.passed)
        self.assertAlmostEqual(report.details["p99_ms"], 150.0)

    def test_p99_above_limit_fails(self) -> None:
        gate = ReadLatencyGate(MigrationLimits())
        for _ in range(989):
            gate.observe(10.0)
        for _ in range(11):
            gate.observe(150.001)
        self.assertFalse(gate.evaluate().passed)

    def test_insufficient_samples_fail(self) -> None:
        gate = ReadLatencyGate(MigrationLimits())
        for _ in range(99):
            gate.observe(1.0)
        self.assertFalse(gate.evaluate().passed)


if __name__ == "__main__":
    unittest.main()
