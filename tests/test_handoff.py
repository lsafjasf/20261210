from __future__ import annotations

import unittest

from sharedstate.contract import GenerationCompatibilityError, SEMANTIC_VERSION
from sharedstate.store import SharedStateStore
from tests.helpers import cleanup, test_dir


class HandoffTests(unittest.TestCase):
    def setUp(self) -> None:
        self.root = test_dir("handoff-")
        self.store = SharedStateStore(self.root / "state.db")
        self.store.initialize(reset=True)
        self.store.register_generation(
            2, label="new", semantic_version=SEMANTIC_VERSION
        )

    def tearDown(self) -> None:
        cleanup(self.root)

    def test_handoff_and_repeated_handoff(self) -> None:
        first = self.store.prepare_handoff(1, 2, handoff_id="h-1", require_ready=True)
        self.assertTrue(first.compatibility.ok)
        self.store.cutover("h-1")
        state = self.store.verify_state(expected_epoch=2)
        self.assertTrue(state["ok"])
        committed = self.store.commit_handoff("h-1", state=state, verify=False)
        self.assertEqual(committed.status, "committed")
        rollback = self.store.rollback("h-1")
        self.assertEqual(rollback["active_epoch"], 1)
        self.assertLess(rollback["elapsed_ms"], 2000)

        second = self.store.prepare_handoff(
            1, 2, handoff_id="h-2", require_ready=True
        )
        self.assertTrue(second.compatibility.ok)
        self.store.cutover("h-2")
        state = self.store.verify_state(expected_epoch=2)
        self.store.commit_handoff("h-2", state=state, verify=False)
        self.assertEqual(self.store.meta()["active_epoch"], 2)
        self.assertEqual(self.store.handoff("h-2")["status"], "committed")

    def test_semantic_mismatch_is_rejected_at_prepare(self) -> None:
        self.store.register_generation(2, label="new", semantic_version="9.9.9")
        with self.assertRaises(GenerationCompatibilityError) as context:
            self.store.prepare_handoff(1, 2, handoff_id="bad")
        result = context.exception.result
        self.assertFalse(result.checks["new_matches_active_semantic"])
        self.assertFalse(result.checks["old_new_semantic_equal"])
        self.assertEqual(self.store.meta()["active_epoch"], 1)
        con = self.store.connection()
        try:
            self.assertIsNone(
                con.execute(
                    "SELECT handoff_id FROM handoffs WHERE handoff_id = 'bad'"
                ).fetchone()
            )
        finally:
            con.close()

    def test_stale_write_after_cutover_is_rejected(self) -> None:
        self.store.register_generation(
            2, label="new", semantic_version=SEMANTIC_VERSION
        )
        self.store.prepare_handoff(1, 2, handoff_id="h-stale")
        self.store.cutover("h-stale")
        result = self.store.write("old:late", b"late", epoch=1)
        self.assertFalse(result.committed)
        self.assertEqual(result.reason, "epoch")
        self.assertIsNone(self.store.read("old:late"))

    def test_verify_detects_state_corruption(self) -> None:
        self.store.write("key", b"value", epoch=1)
        con = self.store.connection()
        try:
            con.execute("UPDATE records SET checksum = 'corrupt' WHERE key = 'key'")
        finally:
            con.close()
        state = self.store.verify_state(expected_epoch=1)
        self.assertFalse(state["ok"])
        self.assertTrue(any("record checksum" in item for item in state["errors"]))
