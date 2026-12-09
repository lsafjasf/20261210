import unittest

from coopcg.assignor import (
    cooperative_sticky_assignment,
    migration_plan,
)


class AssignorTest(unittest.TestCase):
    def test_balances_partitions_evenly(self):
        assignment = cooperative_sticky_assignment(
            ["a", "b", "c"], [0, 1, 2, 3, 4, 5], {}
        )
        sizes = sorted(len(ps) for ps in assignment.values())
        self.assertEqual(sizes, [2, 2, 2])
        flat = sorted(p for ps in assignment.values() for p in ps)
        self.assertEqual(flat, [0, 1, 2, 3, 4, 5])

    def test_sticky_keeps_ownership_on_join(self):
        previous = {"a": {0, 1, 2, 3}, "b": {4, 5}}
        assignment = cooperative_sticky_assignment(
            ["a", "b", "c"], [0, 1, 2, 3, 4, 5], previous
        )
        # Only the minimum set moves; a and b keep most of their partitions.
        kept_a = previous["a"] & assignment["a"]
        kept_b = previous["b"] & assignment["b"]
        self.assertGreaterEqual(len(kept_a), 2)
        self.assertGreaterEqual(len(kept_b), 1)
        self.assertEqual(len(assignment["c"]), 2)
        moved, _ = migration_plan(previous, assignment)
        total_moved = sum(len(ps) for ps in moved.values())
        self.assertLessEqual(total_moved, 2)

    def test_leaving_member_frees_everything(self):
        previous = {"a": {0, 1}, "b": {2, 3}}
        assignment = cooperative_sticky_assignment(
            ["b"], [0, 1, 2, 3], previous, leaving={"a"}
        )
        self.assertEqual(assignment, {"b": {0, 1, 2, 3}})

    def test_migration_plan_is_delta_only(self):
        old = {"a": {0, 1}, "b": {2, 3}}
        new = {"a": {0, 2}, "b": {1, 3}}
        revocations, grants = migration_plan(old, new)
        self.assertEqual(revocations, {"a": {1}, "b": {2}})
        self.assertEqual(grants, {"a": {2}, "b": {1}})


if __name__ == "__main__":
    unittest.main()
