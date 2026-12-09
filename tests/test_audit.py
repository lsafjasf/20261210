import unittest

from shard_split import ShardStore, audit_stores, percentile


class PercentileTests(unittest.TestCase):
    def test_nearest_rank_percentile(self):
        samples = list(range(1, 101))
        self.assertEqual(percentile(samples, 50), 50)
        self.assertEqual(percentile(samples, 99), 99)
        self.assertEqual(percentile(samples, 100), 100)
        self.assertEqual(percentile([], 99), 0.0)


class AuditTests(unittest.TestCase):
    def test_clean_convergence(self):
        old = ShardStore("old-shard")
        new = ShardStore("new-shard")
        for index in range(20):
            old.write(f"k{index}", "v", version=index + 1, generation=1)
            new.write(f"k{index}", "v", version=index + 1, generation=2)
        report = audit_stores(old, new)
        self.assertEqual(report.key_count, 20)
        self.assertEqual(report.missing_in_new_count, 0)
        self.assertEqual(report.version_mismatch_count, 0)
        self.assertEqual(report.ownership_conflict_count, 0)

    def test_detects_omission_and_divergence(self):
        old = ShardStore("old-shard")
        new = ShardStore("new-shard")
        old.write("shared", "a", version=2, generation=1)
        new.write("shared", "b", version=1, generation=2)
        old.write("only-old", "x", version=1, generation=1)
        report = audit_stores(old, new)
        self.assertEqual(report.missing_in_new, ["only-old"])
        self.assertEqual(report.version_mismatch_count, 1)
        self.assertEqual(report.ownership_conflict_count, 1)


if __name__ == "__main__":
    unittest.main()
