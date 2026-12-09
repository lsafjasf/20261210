import unittest

from topic_migration.consumer import ConsumerGroup
from topic_migration.migration import (
    MigrationError,
    MigrationPlan,
    TopicMigrator,
)
from topic_migration.model import Cluster, Message
from topic_migration.simulation import SimulationConfig, run_simulation


def build_clusters(partitions: int, per_partition: int):
    source = Cluster("source")
    target = Cluster("target")
    source.create_topic("orders", partitions)
    target.create_topic("orders", partitions)
    for partition in range(partitions):
        for offset in range(per_partition):
            source.append(
                "orders",
                partition,
                Message(msg_id=f"orders-{partition}-{offset}"),
            )
    return source, target


class PlanTests(unittest.TestCase):
    def test_million_backlog_fits_ten_minutes_at_75_percent(self):
        plan = MigrationPlan(
            "source",
            "target",
            "orders",
            partitions=16,
            backlog_messages=1_000_000,
            baseline_rate=5_000,
            throughput_factor=0.75,
        )
        self.assertEqual(plan.effective_rate, 3_750)
        self.assertLess(plan.catch_up_seconds, 600)
        self.assertEqual(plan.violations(), [])

    def test_underprovisioned_baseline_is_rejected(self):
        plan = MigrationPlan(
            "source",
            "target",
            "orders",
            partitions=16,
            backlog_messages=1_000_000,
            baseline_rate=2_000,
            throughput_factor=0.75,
        )
        self.assertGreater(plan.catch_up_seconds, 600)
        self.assertTrue(plan.violations())

    def test_minimum_baseline_keeps_headroom(self):
        plan = MigrationPlan(
            "source",
            "target",
            "orders",
            partitions=16,
            backlog_messages=1_000_000,
            baseline_rate=2_223,
            throughput_factor=0.75,
        )
        self.assertAlmostEqual(plan.minimum_baseline_rate, 2_222.222, places=2)
        self.assertLessEqual(plan.catch_up_seconds, 600)
        self.assertEqual(plan.violations(), [])

    def test_throughput_below_contract_floor_is_rejected(self):
        plan = MigrationPlan(
            "source",
            "target",
            "orders",
            partitions=16,
            backlog_messages=1_000_000,
            baseline_rate=5_000,
            throughput_factor=0.5,
        )
        self.assertIn("throughput_factor", "; ".join(plan.violations()))


class ConsumerTests(unittest.TestCase):
    def test_commit_cannot_rewind(self):
        group = ConsumerGroup("cg", "orders")
        group.commit(0, 10)
        with self.assertRaises(Exception):
            group.commit(0, 9)
        self.assertEqual(group.offset_regressions, 1)

    def test_paused_group_does_not_consume(self):
        source, _ = build_clusters(1, 10)
        group = ConsumerGroup("cg", "orders")
        group.initialize({0: 0})
        group.pause()
        with self.assertRaises(RuntimeError):
            group.consume(source, 0, 5)


class MigrationTests(unittest.TestCase):
    def test_checkpoint_translation_and_zero_loss(self):
        source, target = build_clusters(3, 40)
        group = ConsumerGroup("cg", "orders")
        group.initialize({0: 0, 1: 0, 2: 0})
        group.consume(source, 0, 12)
        group.consume(source, 2, 7)
        plan = MigrationPlan(
            "source", "target", "orders", 3, 120, baseline_rate=5_000
        )
        migrator = TopicMigrator(source, target, "orders", group, plan)
        report = migrator.migrate()

        self.assertTrue(report.ok, report.failures)
        self.assertEqual(migrator.target_group.positions, {0: 12, 1: 0, 2: 7})
        self.assertEqual(report.acked_messages, 19)
        self.assertEqual(report.acked_lost, 0)
        self.assertEqual(report.offset_disorders, 0)

        for partition in range(3):
            migrator.target_group.consume(target, partition, 100)
        report = migrator.verify()
        self.assertTrue(report.ok, report.failures)
        self.assertEqual(report.consumer_deliveries, 120)
        self.assertEqual(report.duplicate_deliveries, 0)
        self.assertEqual(migrator.target_group.positions, {0: 40, 1: 40, 2: 40})

    def test_freeze_rejects_writes_after_watermark(self):
        source, target = build_clusters(1, 20)
        group = ConsumerGroup("cg", "orders")
        group.initialize({0: 0})
        plan = MigrationPlan("source", "target", "orders", 1, 20, baseline_rate=5_000)
        migrator = TopicMigrator(source, target, "orders", group, plan)
        migrator.begin()
        migrator.copy_all()
        migrator.freeze()
        source.append("orders", 0, Message("late-write"))
        with self.assertRaises(MigrationError):
            migrator.drain_tail()

    def test_rollback_before_cutover_discards_target_draft(self):
        source, target = build_clusters(1, 10)
        group = ConsumerGroup("cg", "orders")
        group.initialize({0: 0})
        plan = MigrationPlan("source", "target", "orders", 1, 10, baseline_rate=5_000)
        migrator = TopicMigrator(source, target, "orders", group, plan)
        migrator.begin()
        migrator.copy_all()
        migrator.rollback()

        self.assertEqual(migrator.state.value, "rolled_back")
        self.assertNotIn("orders", target.topics)
        self.assertFalse(group.paused)


class SlaTests(unittest.TestCase):
    def test_duplicate_rate_is_strictly_below_one_basis_point(self):
        passing = run_simulation(
            SimulationConfig(
                backlog_messages=100_000,
                partitions=8,
                duplicate_injections=10,
            )
        )
        self.assertTrue(passing.ok, passing.report["failures"])
        self.assertLess(passing.report["duplicate_rate"], 0.0001)

        failing = run_simulation(
            SimulationConfig(
                backlog_messages=100_000,
                partitions=8,
                duplicate_injections=11,
            )
        )
        self.assertFalse(failing.ok)
        self.assertIn(
            "duplicate delivery rate",
            " ".join(failing.report["failures"]),
        )

    def test_million_message_simulation_meets_all_requirements(self):
        result = run_simulation(
            SimulationConfig(
                backlog_messages=1_000_000,
                partitions=16,
                initial_consumed=50_000,
            )
        )
        self.assertTrue(result.ok, result.report["failures"])
        self.assertLess(result.report["elapsed_seconds"], 600)
        self.assertEqual(result.source_messages, 1_000_000)
        self.assertEqual(result.target_messages, 1_000_000)
        self.assertEqual(result.report["acked_lost"], 0)
        self.assertEqual(result.report["offset_disorders"], 0)
        self.assertLess(result.report["duplicate_rate"], 0.0001)


if __name__ == "__main__":
    unittest.main()
