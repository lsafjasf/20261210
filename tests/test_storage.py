import unittest

from shard_split.storage import ShardStore, WriteOutcome


class ShardStoreTests(unittest.TestCase):
    def setUp(self):
        self.store = ShardStore("test-shard")

    def test_applies_write_and_reads_record(self):
        outcome = self.store.write("k", "v", version=1, generation=0)
        self.assertEqual(outcome, WriteOutcome.APPLIED)
        record = self.store.read("k")
        self.assertEqual(record.value, "v")
        self.assertEqual(record.version, 1)
        self.assertFalse(record.tombstone)

    def test_idempotent_retry_collapses_to_one_write(self):
        first = self.store.write("k", "v", version=1, generation=0,
                                 idempotency_key="idem-1")
        second = self.store.write("k", "v", version=2, generation=0,
                                  idempotency_key="idem-1")
        self.assertEqual(first, WriteOutcome.APPLIED)
        self.assertEqual(second, WriteOutcome.IDEMPOTENT_HIT)
        self.assertEqual(self.store.read("k").version, 1)
        self.assertEqual(self.store.stats.idempotent_hits, 1)
        self.assertEqual(self.store.stats.client_writes, 1)

    def test_idempotency_token_reused_against_other_key_conflicts(self):
        self.store.write("k1", "v1", version=1, generation=0,
                         idempotency_key="idem-1")
        outcome = self.store.write("k2", "v2", version=2, generation=0,
                                   idempotency_key="idem-1")
        self.assertEqual(outcome, WriteOutcome.STALE_GENERATION)
        self.assertEqual(self.store.stats.write_token_conflicts, 1)

    def test_older_version_never_overwrites_newer(self):
        self.store.write("k", "new", version=5, generation=0)
        outcome = self.store.write("k", "old", version=4, generation=0)
        self.assertEqual(outcome, WriteOutcome.STALE_VERSION)
        self.assertEqual(self.store.read("k").value, "new")
        self.assertEqual(self.store.stats.stale_writes_ignored, 1)

    def test_generation_fence_rejects_stale_writers(self):
        self.store.bump_generation(3)
        outcome = self.store.write("k", "v", version=1, generation=2)
        self.assertEqual(outcome, WriteOutcome.STALE_GENERATION)
        self.assertIsNone(self.store.read("k"))

    def test_tombstone_accounting(self):
        self.store.write("k", "v", version=1, generation=0)
        self.store.write("k", "", version=2, generation=0, tombstone=True)
        stats = self.store.stats_snapshot()
        self.assertEqual(stats["records"], 1)
        self.assertEqual(stats["live"], 0)
        self.assertEqual(stats["tombstones"], 1)
        self.store.write("k", "v2", version=3, generation=0)
        stats = self.store.stats_snapshot()
        self.assertEqual(stats["live"], 1)
        self.assertEqual(stats["tombstones"], 0)


if __name__ == "__main__":
    unittest.main()
