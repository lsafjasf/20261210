import threading
import unittest
from pathlib import Path

from batchwal import GroupCommitLog, recover_directory
from tests.helpers import temporary_directory


class GroupCommitTests(unittest.TestCase):
    def test_concurrent_group_batches_are_durable_and_unique(self) -> None:
        with temporary_directory() as tmp:
            root = Path(tmp) / "group-wal"
            producers = 8
            batches_per_producer = 12
            records_per_batch = 3
            errors: list[BaseException] = []
            barrier = threading.Barrier(producers)

            with GroupCommitLog(
                root,
                segment_max_bytes=8192,
                flush_interval_ms=1.0,
            ) as log:
                def worker(producer_id: int) -> None:
                    try:
                        barrier.wait(timeout=5)
                        for batch_index in range(batches_per_producer):
                            records = [
                                f"group|{producer_id}|{batch_index}|{item}".encode()
                                for item in range(records_per_batch)
                            ]
                            log.commit_batch(records)
                    except BaseException as exc:  # pragma: no cover - asserted below
                        errors.append(exc)

                threads = [
                    threading.Thread(target=worker, args=(producer_id,))
                    for producer_id in range(producers)
                ]
                for thread in threads:
                    thread.start()
                for thread in threads:
                    thread.join(timeout=30)

                stats = log.group_stats()
                self.assertGreater(stats["group_count"], 0)
                self.assertGreater(stats["group_size_avg"], 1.0)

            self.assertFalse(errors, errors)
            report = recover_directory(root)
            expected = producers * batches_per_producer * records_per_batch
            self.assertTrue(report.ok, report.conflicts)
            self.assertEqual(expected, len(report.records))
            self.assertEqual(list(range(1, expected + 1)), [r.lsn for r in report.records])
            self.assertEqual(0, len(report.duplicate_lsns))


if __name__ == "__main__":
    unittest.main()
