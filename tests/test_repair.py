import random
import unittest

from verificationtree import (
    FaultInjector,
    IsolatedReader,
    RepairManager,
    ReplicaRepairSource,
    TransientRepairError,
    TreeScanner,
    VerificationArchive,
)
from verificationtree.repair import RepairSource


def make_damaged(seed: int = 4, fault_count: int = 3):
    rng = random.Random(seed)
    payload = {
        f"obj-{index:03d}": [rng.randbytes(96) for _ in range(4)]
        for index in range(6)
    }
    archive = VerificationArchive.build(payload, 96)
    snapshot = {
        coordinate: archive.store.get(*coordinate)
        for coordinate in archive.store.coordinates()
    }
    faults = FaultInjector(archive, seed=seed).inject(fault_count, 2)
    return archive, payload, snapshot, faults


class RepairTests(unittest.TestCase):
    def test_retry_recovers_after_transient_failures(self) -> None:
        archive, payload, snapshot, faults = make_damaged()
        scan = TreeScanner(archive).scan()
        flaky = {coordinate: 2 for coordinate in scan.coordinates}
        source = ReplicaRepairSource(snapshot, flaky)
        manager = RepairManager(
            archive, source, base_backoff_ms=1, max_backoff_ms=2, workers=3
        )
        report = manager.repair(scan.locations)
        self.assertTrue(report.success)
        self.assertEqual(report.repaired_count, len(faults))
        self.assertEqual(report.total_retries, 2 * len(faults))
        self.assertEqual(
            source.injected_failures, 2 * len(faults)
        )
        for outcome in report.outcomes:
            self.assertEqual(outcome.attempts, 3)
            self.assertTrue(outcome.errors)
        self.assertTrue(TreeScanner(archive).scan().is_clean)
        reader = IsolatedReader(archive)
        for object_id, blocks in payload.items():
            self.assertEqual(reader.read_object(object_id), b"".join(blocks))

    def test_persistent_failure_does_not_block_other_repairs(self) -> None:
        archive, _, snapshot, faults = make_damaged(fault_count=3)
        scan = TreeScanner(archive).scan()
        coordinates = scan.coordinates

        class AlwaysFailingSource:
            def __init__(self) -> None:
                self.healthy = ReplicaRepairSource(snapshot)

            def fetch(self, object_id, block_index, expected_hash):
                if (object_id, block_index) == coordinates[0]:
                    raise TransientRepairError("修复源永久不可用")
                return self.healthy.fetch(
                    object_id, block_index, expected_hash
                )

        manager = RepairManager(
            archive,
            AlwaysFailingSource(),
            max_attempts=2,
            base_backoff_ms=1,
            max_backoff_ms=1,
            workers=3,
        )
        report = manager.repair(scan.locations)
        self.assertEqual(report.failed_count, 1)
        self.assertEqual(report.repaired_count, len(coordinates) - 1)
        remaining = TreeScanner(archive).scan().coordinates
        self.assertEqual(remaining, [coordinates[0]])

    def test_deadline_guard_uses_configured_limit(self) -> None:
        archive, _, snapshot, _ = make_damaged(fault_count=1)
        scan = TreeScanner(archive).scan()
        manager = RepairManager(
            archive,
            ReplicaRepairSource(snapshot),
            deadline_ms=0.0,
        )
        report = manager.repair(scan.locations)
        self.assertFalse(report.success)
        self.assertTrue(report.deadline_exceeded)
        self.assertFalse(report.within_deadline)
        self.assertEqual(report.outcomes[0].attempts, 0)


if __name__ == "__main__":
    unittest.main()
