import unittest

from lsm_compaction.lifecycle import FileState, IllegalStateTransition, can_transition, require_transition


class LifecycleTest(unittest.TestCase):
    def test_legal_path(self) -> None:
        order = [FileState.TEMP, FileState.ACTIVE, FileState.RETIRED, FileState.DELETED]
        for src, dst in zip(order, order[1:]):
            self.assertTrue(can_transition(src, dst))
            require_transition(src, dst)

    def test_temp_may_be_aborted_to_deleted(self) -> None:
        self.assertTrue(can_transition(FileState.TEMP, FileState.DELETED))

    def test_illegal_transitions(self) -> None:
        self.assertFalse(can_transition(FileState.DELETED, FileState.ACTIVE))
        self.assertFalse(can_transition(FileState.RETIRED, FileState.ACTIVE))
        with self.assertRaises(IllegalStateTransition):
            require_transition(FileState.DELETED, FileState.RETIRED)


if __name__ == "__main__":
    unittest.main()
