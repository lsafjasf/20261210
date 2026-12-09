import time
import unittest

from coopcg import Broker, Consumer, FencedError, GroupCoordinator, Metrics


class CoordinatorTest(unittest.TestCase):
    def setUp(self):
        self.broker = Broker("t", 4)
        for partition in range(4):
            self.broker.produce(partition, 500)
        self.metrics = Metrics(self.broker, sample_interval=0.005)
        self.coordinator = GroupCoordinator(
            self.broker,
            self.metrics,
            session_timeout=0.3,
            reap_interval=0.01,
        )

    def tearDown(self):
        self.coordinator.stop()
        self.metrics.stop()

    def test_stale_epoch_is_fenced_on_commit(self):
        first = Consumer(
            "a", self.broker, self.coordinator, self.metrics
        ).start()
        time.sleep(0.3)
        stale_epoch = first._epoch
        # A later generation (warm join) invalidates the old epoch.
        second = Consumer(
            "b", self.broker, self.coordinator, self.metrics
        ).start()
        time.sleep(0.4)
        with self.assertRaises(FencedError):
            self.coordinator.commit_offset("a", stale_epoch, 0, 10)
        first.request_stop()
        second.request_stop()
        first.join(5)
        second.join(5)

    def test_unknown_owner_cannot_commit_partition(self):
        consumer = Consumer(
            "a", self.broker, self.coordinator, self.metrics
        ).start()
        peer = Consumer(
            "b", self.broker, self.coordinator, self.metrics
        ).start()
        time.sleep(0.4)
        foreign = next(iter(peer.assignment))
        with self.assertRaises(FencedError):
            self.coordinator.commit_offset(
                "a", consumer._epoch, foreign, 5
            )
        consumer.request_stop()
        peer.request_stop()
        consumer.join(5)
        peer.join(5)

    def test_crash_reassigns_partitions_without_loss(self):
        consumers = [
            Consumer(f"c{i}", self.broker, self.coordinator, self.metrics)
            .start()
            for i in range(2)
        ]
        time.sleep(0.4)
        consumers[0].crash()
        replacement = Consumer(
            "c2", self.broker, self.coordinator, self.metrics
        ).start()
        time.sleep(0.8)
        consumers[1].request_stop()
        replacement.request_stop()
        consumers[1].join(5)
        replacement.join(5)
        delivered, duplicates = self.metrics.totals()
        self.assertEqual(delivered, self.broker.total_records())
        self.assertEqual(self.broker.total_committed(), delivered)
        self.assertLessEqual(
            duplicates / delivered,
            0.0001,
            "duplicate rate must stay below 0.01%",
        )


if __name__ == "__main__":
    unittest.main()
