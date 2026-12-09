import json
import threading
import unittest
from pathlib import Path

from batchwal import (
    BatchCommitLog,
    CorruptLogError,
    recover_directory,
)
from batchwal.frame import encode_batch_frame
from batchwal.frame import HEADER_SIZE
from batchwal.recovery import segment_name
from tests.helpers import temporary_directory


class LogRecoveryTests(unittest.TestCase):
    def test_every_ack_is_a_replayable_boundary(self) -> None:
        with temporary_directory() as tmp:
            root = Path(tmp) / "wal"
            acks = []
            expected: list[bytes] = []
            with BatchCommitLog(root, segment_max_bytes=4096) as log:
                for batch_id in range(1, 6):
                    records = [
                        json.dumps({"batch": batch_id, "item": index}).encode()
                        for index in range(2)
                    ]
                    ack = log.commit_batch(records)
                    acks.append(ack)
                    expected.extend(records)

            report = recover_directory(root)
            self.assertTrue(report.ok, report.conflicts)
            self.assertEqual(len(expected), len(report.records))
            self.assertEqual(expected, [record.payload for record in report.records])
            self.assertEqual([ack.last_lsn for ack in acks], [2, 4, 6, 8, 10])
            self.assertEqual(
                [record.lsn for record in report.records],
                list(range(1, len(expected) + 1)),
            )
            for ack, boundary in zip(acks, report.batches):
                boundary_dict = boundary.boundary
                self.assertEqual(ack.batch_id, boundary_dict["batch_id"])
                self.assertEqual(ack.offset, boundary_dict["frame_offset"])
                self.assertEqual(ack.frame_size, boundary_dict["frame_size"])

    def test_reopen_continues_lsn_and_segment_chain(self) -> None:
        with temporary_directory() as tmp:
            root = Path(tmp) / "wal"
            with BatchCommitLog(root, segment_max_bytes=80) as log:
                log.commit_batch([b"one"])
                log.commit_batch([b"two"])
            with BatchCommitLog(root, segment_max_bytes=80) as reopened:
                ack = reopened.commit_batch([b"three"])
                self.assertEqual(3, ack.base_lsn)
                self.assertEqual(4, reopened.next_lsn)

            report = recover_directory(root)
            self.assertTrue(report.lsn_sequence_ok)
            self.assertEqual([b"one", b"two", b"three"], [r.payload for r in report.records])
            self.assertEqual(4, len(report.segment_scans))

    def test_torn_tail_is_excluded_but_acked_records_survive(self) -> None:
        with temporary_directory() as tmp:
            root = Path(tmp) / "wal"
            with BatchCommitLog(root, segment_max_bytes=4096) as log:
                for index in range(20):
                    log.commit_batch([f"acked-{index}".encode()])

            segment_files = sorted((root).glob("seg-*.wal"))
            last_segment = segment_files[-1]
            torn_frame = encode_batch_frame(999, 999, [b"torn"])
            with last_segment.open("ab") as handle:
                handle.write(torn_frame[: HEADER_SIZE + 8])
                handle.flush()

            report = recover_directory(root)
            self.assertTrue(report.ok)
            self.assertEqual(20, len(report.records))
            self.assertEqual(
                [f"acked-{index}".encode() for index in range(20)],
                [record.payload for record in report.records],
            )
            self.assertTrue(any(anomaly.kind == "truncated_frame" for anomaly in report.anomalies))

            with BatchCommitLog(root) as log:
                ack = log.commit_batch([b"after-repair"])
                self.assertEqual(21, ack.base_lsn)
            final = recover_directory(root)
            self.assertEqual(21, len(final.records))
            self.assertTrue(final.lsn_sequence_ok)

    def test_concurrent_batches_have_unique_contiguous_lsns(self) -> None:
        with temporary_directory() as tmp:
            root = Path(tmp) / "wal"
            producer_count = 8
            batches_per_producer = 25
            records_per_batch = 3
            acks: list = []
            errors: list[BaseException] = []
            barrier = threading.Barrier(producer_count)

            with BatchCommitLog(root, segment_max_bytes=4096) as log:
                def producer(producer_id: int) -> None:
                    try:
                        barrier.wait(timeout=5)
                        for batch_index in range(batches_per_producer):
                            records = [
                                json.dumps(
                                    {
                                        "producer": producer_id,
                                        "batch": batch_index,
                                        "item": item_index,
                                    },
                                    separators=(",", ":"),
                                ).encode()
                                for item_index in range(records_per_batch)
                            ]
                            ack = log.commit_batch(records)
                            acks.append(ack)
                    except BaseException as exc:  # captured for assertion
                        errors.append(exc)

                threads = [threading.Thread(target=producer, args=(pid,)) for pid in range(producer_count)]
                for thread in threads:
                    thread.start()
                for thread in threads:
                    thread.join(timeout=30)

            self.assertFalse(errors, errors)
            self.assertEqual(producer_count * batches_per_producer, len(acks))
            expected_total = producer_count * batches_per_producer * records_per_batch
            report = recover_directory(root)
            self.assertTrue(report.ok, report.conflicts)
            self.assertEqual(expected_total, len(report.records))
            self.assertEqual(list(range(1, expected_total + 1)), [r.lsn for r in report.records])
            self.assertEqual(0, len(report.duplicate_lsns))
            payloads = [record.payload for record in report.records]
            self.assertEqual(expected_total, len(set(payloads)))

    def test_identical_duplicate_lsn_is_deduplicated(self) -> None:
        with temporary_directory() as tmp:
            root = Path(tmp)
            frame = encode_batch_frame(batch_id=1, base_lsn=1, records=[b"same"])
            (root / segment_name(1)).write_bytes(frame + frame)

            report = recover_directory(root)
            self.assertTrue(report.ok)
            self.assertEqual(1, len(report.records))
            self.assertEqual(1, len(report.duplicate_lsns))
            self.assertTrue(report.duplicate_lsns[0]["identical"])

            with BatchCommitLog(root) as log:
                ack = log.commit_batch([b"next"])
                self.assertEqual(2, ack.base_lsn)

    def test_conflicting_duplicate_lsn_refuses_open(self) -> None:
        with temporary_directory() as tmp:
            root = Path(tmp)
            first = encode_batch_frame(batch_id=1, base_lsn=1, records=[b"one"])
            conflicting = encode_batch_frame(batch_id=2, base_lsn=1, records=[b"two"])
            (root / segment_name(1)).write_bytes(first + conflicting)

            report = recover_directory(root)
            self.assertFalse(report.consistent)
            self.assertEqual(1, len(report.conflicts))
            with self.assertRaises(CorruptLogError):
                BatchCommitLog(root)


if __name__ == "__main__":
    unittest.main()
