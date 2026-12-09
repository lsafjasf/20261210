from __future__ import annotations

import os
import shutil
import sys
import tempfile
import time
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from wal_rotation import (  # noqa: E402
    TailFollower,
    WalCorruptionError,
    WalLockError,
    WalRoller,
    recover_root,
)
from wal_rotation.crash import run_crash_matrix  # noqa: E402
from wal_rotation.frame import (  # noqa: E402
    FRAME_HEADER_BYTES,
    encode_record,
    scan_segment,
)
from wal_rotation.scenarios import (  # noqa: E402
    run_rotation_storm,
    run_throughput_comparison,
)


class WalTestCase(unittest.TestCase):
    def setUp(self) -> None:
        (REPO_ROOT / ".tmp").mkdir(exist_ok=True)
        self.temp_dir = Path(
            tempfile.mkdtemp(prefix="wal-rotation-test-", dir=REPO_ROOT / ".tmp")
        )

    def tearDown(self) -> None:
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def path(self, name: str) -> str:
        return str(self.temp_dir / name)


class FrameTests(WalTestCase):
    def test_frame_roundtrip_and_crc_failure(self) -> None:
        frame = encode_record(7, 3, b"abc-payload")
        from wal_rotation.frame import decode_record_frame

        decoded = decode_record_frame(frame, 123)
        self.assertEqual(decoded.lsn, 7)
        self.assertEqual(decoded.segment_id, 3)
        self.assertEqual(decoded.offset, 123)
        self.assertEqual(decoded.payload, b"abc-payload")

        corrupted = bytearray(frame)
        corrupted[FRAME_HEADER_BYTES + 2] ^= 0xFF
        with self.assertRaises(ValueError):
            decode_record_frame(bytes(corrupted), 0)

    def test_torn_tail_is_excluded_and_truncated(self) -> None:
        root = self.path("torn")
        with WalRoller(root, fsync=True) as wal:
            for index in range(6):
                wal.append(f"record-{index}".encode())
            last_path = wal._active.path

        with open(last_path, "ab") as fp:
            fp.write(encode_record(99, 99, b"torn")[:17])
            fp.flush()
            os.fsync(fp.fileno())

        scan = scan_segment(last_path)
        self.assertEqual(len(scan.records), 6)
        self.assertTrue(scan.is_torn_tail)
        self.assertGreater(scan.repaired_bytes, 0)

        report = recover_root(root, repair_torn=True)
        self.assertTrue(report.ok, report.errors)
        self.assertEqual([record.lsn for record in report.records], list(range(1, 7)))
        repaired_scan = scan_segment(last_path)
        self.assertEqual(repaired_scan.file_size, repaired_scan.valid_end)

        with WalRoller(root, fsync=True) as wal:
            next_record = wal.append(b"after-repair")
        self.assertEqual(next_record.lsn, 7)


class SegmentRotationTests(WalTestCase):
    def test_rotation_preserves_order_and_empty_generations(self) -> None:
        root = self.path("basic")
        with WalRoller(root, fsync=True) as wal:
            for index in range(3):
                wal.append(f"before-{index}".encode())
            first = wal.rotate(reason="test")
            second = wal.rotate(reason="test")
            for index in range(2):
                wal.append(f"after-{index}".encode())
            self.assertEqual(wal.rotation_count, 2)

        report = recover_root(root)
        self.assertTrue(report.ok, report.errors)
        self.assertEqual(report.record_count, 5)
        self.assertEqual(report.segment_ids, [1, 2, 3])
        self.assertEqual([record.lsn for record in report.records], [1, 2, 3, 4, 5])
        self.assertEqual(
            [record.segment_id for record in report.records], [1, 1, 1, 3, 3]
        )
        self.assertEqual(first.old_segment_id, 1)
        self.assertEqual(first.new_segment_id, 2)
        self.assertEqual(second.old_segment_id, 2)
        self.assertEqual(second.new_segment_id, 3)

    def test_tail_follower_reads_across_rotations(self) -> None:
        root = self.path("follow")
        with WalRoller(root, fsync=True) as wal:
            for round_index in range(12):
                wal.append(f"round-{round_index}".encode())
                wal.rotate(reason="follow-test")

        with TailFollower(root, poll_interval=0.001) as follower:
            records = []
            for _ in range(12):
                record = follower.next_record(timeout=2.0)
                self.assertIsNotNone(record)
                records.append(record)
            self.assertIsNone(follower.next_record(timeout=0.05))

        self.assertEqual([record.lsn for record in records], list(range(1, 13)))
        self.assertEqual([record.segment_id for record in records], list(range(1, 13)))

    def test_1000_rotation_concurrent_tail_storm(self) -> None:
        report = run_rotation_storm(
            self.path("storm-1000"),
            rotations=1000,
            writer_threads=2,
            records_per_writer=10,
            reader_threads=2,
            reader_timeout=15.0,
        )
        self.assertTrue(report["passed"], report["failures"])
        for name, passed in report["checks"].items():
            self.assertTrue(passed, f"{name}: {report['checks']}")
        self.assertLessEqual(report["timing"]["recovery_open_seconds"], 5.0)
        self.assertLessEqual(report["cpu"]["peak_cpu_cores"], 2.0)

    def test_auto_rotate_creates_generations_without_pause(self) -> None:
        root = self.path("auto")
        with WalRoller(root, fsync=False, segment_max_bytes=256, auto_rotate=True) as wal:
            for batch in range(5):
                for _ in range(6):
                    wal.append(b"x" * 100)
                deadline = time.monotonic() + 5.0
                while wal.rotation_count <= batch and time.monotonic() < deadline:
                    time.sleep(0.01)
                self.assertGreater(wal.rotation_count, batch)
            self.assertGreaterEqual(wal.rotation_count, 5)

        report = recover_root(root)
        self.assertTrue(report.ok, report.errors)
        self.assertEqual(report.record_count, 30)
        self.assertTrue(report.lsn_sequence_ok())

    def test_directory_lock_is_exclusive(self) -> None:
        root = self.path("lock")
        with WalRoller(root) as wal:
            wal.append(b"locked")
            with self.assertRaises(WalLockError):
                WalRoller(root)

    def test_subprocess_kill_recovery_matrix(self) -> None:
        matrix = run_crash_matrix(self.path("crash"), cases=1, duration_seconds=0.35)
        self.assertTrue(matrix["passed"], matrix)
        self.assertLessEqual(matrix["max_recovery_seconds"], 5.0)

    def test_throughput_ratio_gate_smoke(self) -> None:
        report = run_throughput_comparison(
            self.path("throughput"),
            rotations=1000,
            records_per_rotation=128,
            payload_size=128,
            fsync=False,
            probes=1,
            minimum_ratio=0.65,
        )
        self.assertTrue(report["passed"], report)
        self.assertGreaterEqual(report["median_throughput_ratio"], 0.65)
if __name__ == "__main__":
    unittest.main()
