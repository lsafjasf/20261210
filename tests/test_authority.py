from __future__ import annotations

import tempfile
import threading
import time
import unittest
from pathlib import Path

from failover import (
    AcknowledgedWrite,
    DurableWriteLedger,
    FailoverConfig,
    WriteAuthority,
)


class _BlockingLedger(DurableWriteLedger):
    def __init__(self) -> None:
        super().__init__()
        self.record_started = threading.Event()
        self.release_record = threading.Event()

    def record(self, write: AcknowledgedWrite) -> None:
        self.record_started.set()
        self.release_record.wait(timeout=2.0)
        super().record(write)


class WriteAuthorityTests(unittest.TestCase):
    def test_freeze_cannot_race_past_an_acknowledged_commit(self) -> None:
        ledger = _BlockingLedger()
        authority = WriteAuthority(ledger)
        authority.grant_initial("primary-a", epoch=1)
        accepted: list[bool] = []

        def commit() -> None:
            accepted.append(
                authority.acknowledge(
                    AcknowledgedWrite(
                        lsn=50,
                        write_id="inflight",
                        cluster_id="primary-a",
                        epoch=1,
                        acknowledged_at_s=1.0,
                    ),
                    "primary-a",
                    1,
                )
            )

        commit_thread = threading.Thread(target=commit)
        commit_thread.start()
        self.assertTrue(ledger.record_started.wait(timeout=1.0))

        snapshot: list[object] = []
        freeze_thread = threading.Thread(
            target=lambda: snapshot.append(authority.freeze_and_capture())
        )
        freeze_thread.start()
        time.sleep(0.05)
        self.assertTrue(freeze_thread.is_alive())

        ledger.release_record.set()
        commit_thread.join(timeout=1.0)
        freeze_thread.join(timeout=1.0)

        self.assertEqual([True], accepted)
        self.assertEqual(1, len(snapshot))
        self.assertEqual(50, snapshot[0].target_lsn)
        self.assertIsNone(authority.writable_cluster)

    def test_ledger_watermark_survives_restart(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            path = Path(temp_dir) / "writes.jsonl"
            ledger = DurableWriteLedger(path)
            authority = WriteAuthority(ledger)
            authority.grant_initial("primary-a", epoch=1)
            for lsn in (7, 19, 41):
                self.assertTrue(
                    authority.acknowledge(
                        AcknowledgedWrite(
                            lsn=lsn,
                            write_id=f"write-{lsn}",
                            cluster_id="primary-a",
                            epoch=1,
                            acknowledged_at_s=float(lsn),
                        ),
                        "primary-a",
                        1,
                    )
                )
            reopened = DurableWriteLedger(path)
            self.assertEqual(41, reopened.high_watermark)
            self.assertEqual(3, len(reopened.records))

    def test_budget_ceilings_are_enforced(self) -> None:
        with self.assertRaises(ValueError):
            FailoverConfig(write_reject_budget_s=8.5)
        with self.assertRaises(ValueError):
            FailoverConfig(takeover_budget_s=15.5)
        with self.assertRaises(ValueError):
            FailoverConfig(read_p99_budget_ms=200.5)


if __name__ == "__main__":
    unittest.main()
