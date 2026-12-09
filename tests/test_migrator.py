import random
import threading
import unittest

from shard_split import (
    ShardMigrator,
    ShardStore,
    audit_stores,
    run_load,
)


def build_migrator(rows_per_second=20000.0):
    old = ShardStore("old-shard")
    new = ShardStore("new-shard")
    rng = random.Random(20261210)
    return ShardMigrator(
        old, new, partition_count=8,
        migration_rows_per_second=rows_per_second, rng=rng)


class PhaseMachineTests(unittest.TestCase):
    def test_phase_progression_and_generation_tokens(self):
        migrator = build_migrator()
        self.assertEqual(migrator.phase, "old_only")
        token = migrator.begin_dual_write()
        self.assertEqual(token, 1)
        migrator.start_migration()
        self.assertEqual(migrator.phase, "migrating")
        self.assertTrue(migrator.wait_for_migration(timeout=10))
        cutover_ms = migrator.cut_over()
        self.assertEqual(migrator.phase, "cut_over")
        self.assertEqual(migrator.generation, 2)
        self.assertLess(cutover_ms, 10_000.0)
        rollback_ms = migrator.roll_back()
        self.assertEqual(migrator.phase, "rolled_back")
        self.assertEqual(migrator.generation, 3)
        self.assertLess(rollback_ms, 5_000.0)

    def test_cutover_requires_completed_backfill(self):
        migrator = build_migrator()
        for index in range(100):
            migrator.client_write(f"key-{index}", "v")
        migrator.begin_dual_write()
        migrator.start_migration()
        with self.assertRaises(RuntimeError):
            migrator.cut_over()
        migrator.roll_back()


class ConvergenceTests(unittest.TestCase):
    def test_zero_omission_after_full_migration(self):
        migrator = build_migrator()
        old, new = migrator.old_shard, migrator.new_shard
        for index in range(500):
            migrator.client_write(
                f"key-{index:08d}", f"value-{index}",
                idempotency_key=f"seed-{index}")
        migrator.begin_dual_write()
        migrator.start_migration()
        self.assertTrue(migrator.wait_for_migration(timeout=10))
        migrator.verify_and_repair()
        migrator.cut_over()

        report = audit_stores(old, new, authoritative="new-shard")
        self.assertEqual(report.missing_in_new_count, 0)
        self.assertEqual(report.missing_in_old_count, 0)
        self.assertEqual(report.version_mismatch_count, 0)
        self.assertEqual(report.ownership_conflict_count, 0)
        self.assertEqual(report.duplicate_primary_key_count, 0)
        self.assertEqual(report.store_token_conflict_count, 0)
        copied = sum(p.keys_copied for p in migrator.partitions())
        verified = sum(p.keys_verified for p in migrator.partitions())
        self.assertEqual(copied, 500)
        self.assertEqual(verified, 500)

    def test_rollback_restores_old_shard_authority(self):
        migrator = build_migrator()
        old, new = migrator.old_shard, migrator.new_shard
        for index in range(200):
            migrator.client_write(f"key-{index:08d}", "v")
        migrator.begin_dual_write()
        migrator.start_migration()
        migrator.wait_for_migration(timeout=10)
        migrator.roll_back()
        result = migrator.client_write(
            "key-after-rollback", "v", idempotency_key="after")
        self.assertTrue(result.accepted)
        self.assertIsNotNone(old.read("key-after-rollback"))
        self.assertIsNone(new.read("key-after-rollback"))
        self.assertEqual(old.generation, migrator.generation)
        self.assertEqual(new.generation, migrator.generation)

    def test_concurrent_writers_survive_rollback_without_errors(self):
        migrator = build_migrator()
        for index in range(300):
            migrator.client_write(f"key-{index:08d}", "v")
        migrator.begin_dual_write()
        migrator.start_migration()

        stats = run_load(
            migrator, threads=8, key_space=300, duration_s=1.0,
            read_ratio=0.4, seed=4242, label="stress")

        def delayed_rollback():
            migrator.roll_back()

        rollback_thread = threading.Timer(0.2, delayed_rollback)
        rollback_thread.start()
        rollback_thread.join()
        self.assertEqual(migrator.phase, "rolled_back")
        self.assertEqual(stats.errors, 0)
        self.assertEqual(stats.error_messages, [])


if __name__ == "__main__":
    unittest.main()
