import random
import threading
import unittest

from verificationtree import (
    FaultInjector,
    IsolatedReader,
    RepairManager,
    ReplicaRepairSource,
    TreeScanner,
    VerificationArchive,
)
from verificationtree.concurrency import (
    damaged_read_probe,
    healthy_read_storm,
)


def build_case(seed: int = 13):
    rng = random.Random(seed)
    payload = {
        f"obj-{index:03d}": [rng.randbytes(128) for _ in range(4)]
        for index in range(6)
    }
    archive = VerificationArchive.build(payload, 128)
    snapshot = {
        coordinate: archive.store.get(*coordinate)
        for coordinate in archive.store.coordinates()
    }
    faults = FaultInjector(archive, seed=seed).inject(3, 2)
    return archive, payload, snapshot, faults


class ConcurrencyTests(unittest.TestCase):
    def test_healthy_storm_has_zero_failures(self) -> None:
        archive, payload, _, faults = build_case()
        damaged = {fault.object_id for fault in faults}
        healthy = [
            object_id
            for object_id in archive.object_ids
            if object_id not in damaged
        ]
        result = healthy_read_storm(
            IsolatedReader(archive),
            healthy,
            threads=8,
            rounds_per_thread=8,
        )
        self.assertEqual(result.attempts, 64)
        self.assertEqual(result.failed, 0)
        self.assertEqual(result.success_rate, 1.0)
        self.assertEqual(result.succeeded, 64)

    def test_damaged_probe_reports_only_exact_coordinates(self) -> None:
        archive, _, _, faults = build_case()
        damaged = sorted({fault.object_id for fault in faults})
        rounds = max(8, len(damaged) + 1)
        result = damaged_read_probe(
            IsolatedReader(archive),
            damaged,
            threads=4,
            iterations=rounds,
        )
        damaged_block_count = len({fault.coordinate for fault in faults})
        self.assertEqual(
            result.corruption_observations,
            damaged_block_count * 4 * rounds,
        )
        self.assertEqual(
            set(result.corruption_coords_seen),
            {fault.coordinate for fault in faults},
        )
        self.assertEqual(result.unexpected_errors, [])

    def test_concurrent_reads_and_repair_have_no_collateral_damage(self) -> None:
        archive, payload, snapshot, faults = build_case()
        scan = TreeScanner(archive).scan()
        damaged = {fault.object_id for fault in faults}
        healthy = [
            object_id
            for object_id in archive.object_ids
            if object_id not in damaged
        ]
        source = ReplicaRepairSource(
            snapshot, {coordinate: 2 for coordinate in scan.coordinates}
        )
        manager = RepairManager(
            archive,
            source,
            workers=3,
            base_backoff_ms=1,
            max_backoff_ms=4,
        )
        storm_holder = {}

        def storm() -> None:
            storm_holder["result"] = healthy_read_storm(
                IsolatedReader(archive),
                healthy,
                threads=6,
                rounds_per_thread=6,
            )

        thread = threading.Thread(target=storm)
        thread.start()
        report = manager.repair(scan.locations)
        thread.join()
        self.assertTrue(report.success)
        self.assertEqual(storm_holder["result"].failed, 0)
        self.assertEqual(storm_holder["result"].attempts, 36)
        self.assertTrue(TreeScanner(archive).scan().is_clean)
        reader = IsolatedReader(archive)
        for object_id, blocks in payload.items():
            self.assertEqual(reader.read_object(object_id), b"".join(blocks))

    def test_fault_injection_is_deterministic(self) -> None:
        archive_a, _, _, faults_a = build_case(seed=17)
        archive_b, _, _, faults_b = build_case(seed=17)
        self.assertEqual(
            [fault.to_dict() for fault in faults_a],
            [fault.to_dict() for fault in faults_b],
        )
        self.assertEqual(
            TreeScanner(archive_a).scan().coordinates,
            TreeScanner(archive_b).scan().coordinates,
        )


if __name__ == "__main__":
    unittest.main()
