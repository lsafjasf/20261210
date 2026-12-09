from __future__ import annotations

import time
import unittest

from crossdb_migrate import DualWriteRouter, MigrationLimits, Operation, ShadowTraffic
from crossdb_migrate.runtime import DualWriteWindow


class ValueStore:
    def __init__(self, values: dict[str, object]) -> None:
        self.values = values
        self.writes: list[Operation] = []

    def execute(self, operation: Operation) -> object:
        if operation.kind == "read":
            return self.values.get(operation.statement)
        self.writes.append(operation)
        self.values[operation.statement] = operation.parameters["value"]
        return None


class ShadowTrafficTests(unittest.TestCase):
    def test_mismatch_is_counted(self) -> None:
        target = ValueStore({"q": {"total": 100}})
        shadow = ShadowTraffic(target)
        shadow.observe_read(
            Operation("read", "q"), {"total": 101}
        )
        self.assertTrue(shadow.drain(2.0))
        stats = shadow.stats()
        self.assertEqual(stats.compared, 1)
        self.assertEqual(stats.mismatches, 1)
        shadow.stop()

    def test_canonical_values_and_target_latency(self) -> None:
        target = ValueStore({"q": [{"amount": 10.0, "name": "ok"}]})
        latencies: list[float] = []
        shadow = ShadowTraffic(target, latency_observer=latencies.append)
        shadow.observe_read(
            Operation("read", "q"), [{"name": "ok", "amount": 10}]
        )
        self.assertTrue(shadow.drain(2.0))
        self.assertEqual(shadow.stats().mismatches, 0)
        self.assertEqual(len(latencies), 1)
        shadow.stop()

    def test_boolean_is_not_treated_as_integer(self) -> None:
        target = ValueStore({"q": {"active": True}})
        shadow = ShadowTraffic(target)
        shadow.observe_read(Operation("read", "q"), {"active": 1})
        self.assertTrue(shadow.drain(2.0))
        self.assertEqual(shadow.stats().mismatches, 1)
        shadow.stop()


class DualWriteTests(unittest.TestCase):
    def test_write_is_mirrored_in_order(self) -> None:
        source = ValueStore({"q": 0})
        target = ValueStore({"q": 0})
        router = DualWriteRouter(source, target)
        for value in range(10):
            router.write(
                Operation("write", "q", {"value": value})
            )
        self.assertTrue(router.drain(2.0))
        stats = router.stats()
        self.assertEqual(stats.source_writes, 10)
        self.assertEqual(stats.mirrored_writes, 10)
        self.assertEqual(target.values["q"], 9)
        router.stop()


class DualWriteWindowTests(unittest.TestCase):
    def test_extension_is_capped_at_five_minutes(self) -> None:
        now = [100.0]
        window = DualWriteWindow(60, 300, clock=lambda: now[0])
        window.start()
        window.extend(300)
        self.assertEqual(window.status().extension_s, 300)
        with self.assertRaises(ValueError):
            window.extend(1)

    def test_expired_window_cannot_be_extended(self) -> None:
        now = [100.0]
        window = DualWriteWindow(10, 300, clock=lambda: now[0])
        window.start()
        now[0] = 111.0
        with self.assertRaises(RuntimeError):
            window.extend(30)

    def test_limits_reject_noncompliant_configuration(self) -> None:
        with self.assertRaises(ValueError):
            MigrationLimits(cutover_timeout_s=10.1)
        with self.assertRaises(ValueError):
            MigrationLimits(max_dual_write_extension_s=301)
        with self.assertRaises(ValueError):
            MigrationLimits(max_extra_storage_ratio=0.31)
        with self.assertRaises(ValueError):
            MigrationLimits(read_p99_limit_ms=151)


if __name__ == "__main__":
    unittest.main()
