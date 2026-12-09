from __future__ import annotations

import sqlite3
import unittest

from sharedstate.contract import SEMANTIC_VERSION
from sharedstate.store import SharedStateStore
from tests.helpers import cleanup, test_dir


class StoreTests(unittest.TestCase):
    def setUp(self) -> None:
        self.root = test_dir("store-")
        self.db_path = self.root / "state.db"
        self.store = SharedStateStore(self.db_path)
        self.store.initialize(reset=True)

    def tearDown(self) -> None:
        cleanup(self.root)

    def test_committed_write_is_visible_and_checksummed(self) -> None:
        result = self.store.write("old:1", b"value", epoch=1)
        self.assertTrue(result.committed)
        record = self.store.read("old:1")
        self.assertIsNotNone(record)
        self.assertEqual(record["value"], b"value")
        self.assertEqual(record["revision"], 1)
        state = self.store.verify_state(expected_epoch=1)
        self.assertTrue(state["ok"])

    def test_stale_epoch_is_rejected_before_any_row_is_written(self) -> None:
        result = self.store.write("stale:1", b"value", epoch=2)
        self.assertFalse(result.committed)
        self.assertEqual(result.reason, "epoch")
        self.assertEqual(result.exit_code, 2)
        self.assertIsNone(self.store.read("stale:1"))

    def test_wrong_semantic_version_is_rejected(self) -> None:
        result = self.store.write(
            "semantic:1",
            b"value",
            epoch=1,
            expected_semantic_version="9.9.9",
        )
        self.assertFalse(result.committed)
        self.assertEqual(result.reason, "semantic")
        self.assertEqual(result.exit_code, 3)
        self.assertIsNone(self.store.read("semantic:1"))

    def test_database_guard_blocks_direct_bypass(self) -> None:
        con = self.store.connection()
        try:
            with self.assertRaises(sqlite3.IntegrityError):
                con.execute(
                    """
                    INSERT INTO write_ledger
                    (key, value_sha256, revision, writer_epoch, semantic_key,
                     authority_seq, handoff_id, checksum, committed_at)
                    VALUES ('bypass', 'bad', 1, 2, ?, 1, NULL, 'bad', 'now')
                    """,
                    (self.store.meta()["active_semantic_key"],),
                )
            con.execute(
                """
                INSERT INTO write_ledger
                (key, value_sha256, revision, writer_epoch, semantic_key,
                 authority_seq, handoff_id, checksum, committed_at)
                VALUES ('direct', 'bad', 1, 1, ?, 1, NULL, 'bad', 'now')
                """,
                (self.store.meta()["active_semantic_key"],),
            )
            with self.assertRaises(sqlite3.IntegrityError):
                con.execute("UPDATE write_ledger SET key = 'changed' WHERE key = 'direct'")
            with self.assertRaises(sqlite3.IntegrityError):
                con.execute("DELETE FROM write_ledger WHERE key = 'direct'")
            with self.assertRaises(sqlite3.IntegrityError):
                con.execute(
                    """
                    INSERT INTO records
                    (key, value, value_sha256, revision, last_seq, writer_epoch,
                     semantic_key, updated_at, checksum)
                    VALUES ('orphan', 'x', 'bad', 1, 999999, 1, ?, 'now', 'bad')
                    """,
                    (self.store.meta()["active_semantic_key"],),
                )
        finally:
            con.close()

    def test_generation_registration_carries_semantics(self) -> None:
        self.store.register_generation(
            2, label="new", semantic_version=SEMANTIC_VERSION
        )
        generation = self.store.generation(2)
        self.assertEqual(generation["semver"], SEMANTIC_VERSION)
        self.assertEqual(generation["role"], "standby")
