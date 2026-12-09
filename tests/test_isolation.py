import random
import unittest

from verificationtree import (
    CorruptBlockError,
    FaultInjector,
    IsolatedReader,
    LegacyWholeTreeError,
    LegacyWholeTreeReader,
    TreeScanner,
    VerificationArchive,
)


def make_archive(seed: int = 7, objects: int = 5, blocks: int = 4):
    rng = random.Random(seed)
    payload = {
        f"obj-{index:03d}": [rng.randbytes(128) for _ in range(blocks)]
        for index in range(objects)
    }
    return VerificationArchive.build(payload, 128), payload


class IsolationTests(unittest.TestCase):
    def test_single_corruption_isolated_to_one_coordinate(self) -> None:
        archive, payload = make_archive()
        faults = FaultInjector(archive, seed=3).inject(1, 1)
        self.assertEqual(len(faults), 1)
        reader = IsolatedReader(archive)
        damaged_object = faults[0].object_id
        with self.assertRaises(CorruptBlockError) as context:
            reader.read_object(damaged_object)
        self.assertEqual(
            (context.exception.object_id, context.exception.block_index),
            faults[0].coordinate,
        )
        for object_id in archive.object_ids:
            if object_id != damaged_object:
                self.assertEqual(
                    reader.read_object(object_id), b"".join(payload[object_id])
                )

    def test_multiple_bad_blocks_localized_exactly(self) -> None:
        archive, _ = make_archive(seed=9, objects=6, blocks=4)
        faults = FaultInjector(archive, seed=9).inject(4, 2)
        injected = {fault.coordinate for fault in faults}
        scan = TreeScanner(archive).scan()
        self.assertEqual(set(scan.coordinates), injected)
        self.assertTrue(
            all(location.kind == "corrupt_block" for location in scan.locations)
        )

    def test_max_faults_per_object_is_respected(self) -> None:
        archive, _ = make_archive(seed=31, objects=3, blocks=6)
        faults = FaultInjector(archive, seed=31).inject(6, 2)
        per_object: dict[str, int] = {}
        for fault in faults:
            per_object[fault.object_id] = per_object.get(fault.object_id, 0) + 1
        self.assertEqual(len(faults), 6)
        self.assertTrue(all(count == 2 for count in per_object.values()))
        scan = TreeScanner(archive).scan()
        self.assertEqual(
            set(scan.coordinates), {fault.coordinate for fault in faults}
        )

    def test_healthy_objects_remain_readable_with_multi_object_damage(self) -> None:
        archive, payload = make_archive(seed=21, objects=8, blocks=3)
        faults = FaultInjector(archive, seed=21).inject(5, 2)
        damaged = {fault.object_id for fault in faults}
        reader = IsolatedReader(archive)
        healthy = [oid for oid in archive.object_ids if oid not in damaged]
        self.assertGreater(len(healthy), 0)
        for object_id in healthy:
            self.assertEqual(
                reader.read_object(object_id), b"".join(payload[object_id])
            )

    def test_legacy_reader_collapses_whole_tree(self) -> None:
        archive, payload = make_archive(seed=5)
        FaultInjector(archive, seed=5).inject(2, 1)
        legacy = LegacyWholeTreeReader(archive)
        healthy_object = next(
            object_id
            for object_id in archive.object_ids
            if object_id
            not in {
                location.object_id
                for location in TreeScanner(archive).scan().locations
            }
        )
        with self.assertRaises(LegacyWholeTreeError):
            legacy.read_object(healthy_object)

    def test_legacy_reader_succeeds_on_clean_archive(self) -> None:
        archive, payload = make_archive(seed=6)
        legacy = LegacyWholeTreeReader(archive)
        object_id = archive.object_ids[0]
        self.assertEqual(
            legacy.read_object(object_id), b"".join(payload[object_id])
        )


if __name__ == "__main__":
    unittest.main()
