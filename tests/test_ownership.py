"""所有权状态机与围栏语义的单元测试。"""

import threading
import time
import unittest

from bluegreen.ownership import OwnershipStore, OwnershipError, Phase
from bluegreen.resources import (
    FencedKV,
    IdempotencyTable,
    StaleTokenError,
    TaskStore,
    Timer,
    TimerRegistry,
)
from bluegreen.service import Cluster


class OwnershipStateMachineTest(unittest.TestCase):
    def setUp(self) -> None:
        self.store = OwnershipStore("shard-a")
        self.store.initial_activate("blue")

    def test_happy_path_epochs_are_monotonic(self) -> None:
        self.assertEqual(self.store.read().epoch, 1)
        draining = self.store.begin_handoff("blue", "green")
        self.assertEqual(draining.phase, Phase.DRAINING)
        self.assertEqual(draining.epoch, 2)
        active = self.store.commit_cutover("blue", "green")
        self.assertEqual(active.owner, "green")
        self.assertEqual(active.epoch, 3)

    def test_wrong_owner_cannot_drive_transition(self) -> None:
        with self.assertRaises(OwnershipError):
            self.store.begin_handoff("green", "blue")

    def test_rollback_issues_new_epoch_and_invalidates_new_owner(self) -> None:
        self.store.begin_handoff("blue", "green")
        self.store.commit_cutover("blue", "green")
        rolled = self.store.rollback("blue", "green")
        self.assertEqual(rolled.owner, "blue")
        self.assertEqual(rolled.phase, Phase.ACTIVE)
        self.assertEqual(rolled.epoch, 4)

    def test_rollback_from_draining(self) -> None:
        self.store.begin_handoff("blue", "green")
        rolled = self.store.rollback("blue", "green")
        self.assertEqual((rolled.owner, rolled.phase), ("blue", Phase.ACTIVE))


class FencingTest(unittest.TestCase):
    def test_kv_rejects_stale_and_foreign_writes(self) -> None:
        kv = FencedKV("sessions")
        kv.put(1, "blue", "k1", "v1")
        # 当前持有者的同 epoch 幂等重试被允许
        kv.put(1, "blue", "k1", "v1-retry")
        self.assertEqual(kv.get("k1"), "v1-retry")
        # 新持有者推进 epoch 后，旧 epoch 一律拒绝
        kv.put(3, "green", "k3", "v3")
        with self.assertRaises(StaleTokenError):
            kv.put(1, "blue", "k4", "stale")
        self.assertIsNone(kv.get("k4"))
        self.assertEqual(kv.stale_write_rejected, 1)

    def test_task_cannot_be_completed_twice_by_different_owners(self) -> None:
        tasks = TaskStore()
        tasks.add(1, "blue", "t1")
        claim = tasks.claim(1, "blue", "t1")
        self.assertIsNotNone(claim)
        # green 尚未取得更高 epoch，同 epoch 非持有者直接被围栏拒绝
        with self.assertRaises(StaleTokenError):
            tasks.claim(1, "green", "t1")
        tasks.complete(1, "blue", "t1", "done")
        # 切换后旧实例完成回写被拒绝
        with self.assertRaises(StaleTokenError):
            tasks.complete(1, "blue", "t1", "double")
        self.assertEqual(tasks.snapshot()["t1"].result, "done")

    def test_idempotency_blocks_duplicate_request(self) -> None:
        idem = IdempotencyTable()
        self.assertTrue(idem.begin(1, "blue", "req-1"))
        self.assertFalse(idem.begin(1, "blue", "req-1"))
        idem.finish(1, "blue", "req-1", "result")
        self.assertEqual(idem.result_of("req-1"), "result")
        self.assertEqual(idem.duplicate_blocked, 1)

    def test_timer_registry_fencing(self) -> None:
        registry = TimerRegistry()
        registry.register(1, "blue", Timer("wake", 0.0, "payload"))
        with self.assertRaises(StaleTokenError):
            registry.cancel(1, "green", "wake")
        registry.cancel(3, "green", "wake")
        self.assertTrue(registry.all_timers()[0].cancelled)


class EndToEndTest(unittest.TestCase):
    def test_clean_switch_metrics(self) -> None:
        from bluegreen.simulation import scenario_clean_switch, assert_acceptance

        cluster = scenario_clean_switch(100, 100)
        metrics = assert_acceptance(cluster, "clean")
        self.assertEqual(metrics.requests_ok, 200)
        self.assertEqual(metrics.double_commits, 0)
        self.assertLessEqual(metrics.switch_seconds, 10.0)

    def test_partitioned_old_instance_cannot_write(self) -> None:
        cluster = Cluster(work_seconds=0.001)
        cluster.bootstrap()
        cluster.blue.enter_partition()
        cluster.controller().switch()
        for index in range(20):
            ok, _ = cluster.blue.handle_request(f"stale-{index}", "payload")
            self.assertFalse(ok)
        self.assertEqual(cluster.metrics.requests_ok, 0)
        self.assertEqual(cluster.metrics.double_commits, 0)

    def test_rollback_within_budget(self) -> None:
        from bluegreen.simulation import scenario_rollback, assert_acceptance

        cluster = scenario_rollback()
        metrics = assert_acceptance(cluster, "rollback")
        self.assertLessEqual(metrics.rollback_seconds, 5.0)
        self.assertEqual(cluster.store.read().owner, "blue")

    def test_concurrent_task_workers_each_task_runs_once(self) -> None:
        cluster = Cluster(work_seconds=0.0005)
        cluster.bootstrap()
        for index in range(100):
            cluster.tasks.add(cluster.blue.token(), "blue", f"task-{index}")

        def worker(instance_name: str) -> None:
            instance = cluster.blue if instance_name == "blue" else cluster.green
            for index in range(100):
                instance.run_task(f"task-{index}")

        threads = [
            threading.Thread(target=worker, args=("blue",)),
            threading.Thread(target=worker, args=("green",)),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        done = [r for r in cluster.tasks.snapshot().values() if r.state.name == "DONE"]
        self.assertEqual(len(done), 100)
        self.assertEqual({r.owner for r in done}, {"blue"})

    def test_timer_fires_exactly_once_after_switch(self) -> None:
        cluster = Cluster(work_seconds=0.0005)
        cluster.bootstrap()
        fire_at = time.monotonic() + 0.05
        cluster.blue.schedule_timer("t1", fire_at, "wake")
        cluster.controller().switch()
        time.sleep(0.15)
        self.assertEqual(cluster.metrics.timers_fired, 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
