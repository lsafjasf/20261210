from __future__ import annotations

import unittest

from failover import (
    AcknowledgedWrite,
    DurableWriteLedger,
    FailoverConfig,
    FailoverController,
    FailoverState,
    ReplicaProbe,
    WriteAuthority,
)


class FakeClock:
    def __init__(self, start_s: float = 100.0) -> None:
        self._now = start_s

    def now(self) -> float:
        return self._now

    def advance(self, seconds: float) -> None:
        self._now += seconds


class FakeSleeper:
    def __init__(self, clock: FakeClock) -> None:
        self._clock = clock

    def sleep(self, seconds: float) -> None:
        self._clock.advance(seconds)


class FakeReplica:
    def __init__(
        self,
        clock: FakeClock,
        cluster_id: str = "standby-b",
        applied_lsn: int = 70,
        received_lsn: int = 100,
        apply_rate_lsn_per_s: float = 20.0,
        read_p99_ms: float = 120.0,
        read_recovers_at_s: float | None = None,
    ) -> None:
        self._clock = clock
        self.cluster_id = cluster_id
        self._applied_lsn = applied_lsn
        self.received_lsn = received_lsn
        self.apply_rate_lsn_per_s = apply_rate_lsn_per_s
        self._slow_read_p99_ms = read_p99_ms
        self._read_p99_ms = 120.0
        self._started_at_s = clock.now()
        self._read_recovers_at_s = read_recovers_at_s
        self.healthy = True

    def probe(self, cluster_id: str) -> ReplicaProbe:
        if cluster_id != self.cluster_id:
            return ReplicaProbe(
                cluster_id=cluster_id,
                applied_lsn=0,
                received_lsn=0,
                apply_rate_lsn_per_s=0.0,
                read_p99_ms=1000.0,
                observed_at_s=self._clock.now(),
                healthy=False,
            )
        elapsed = max(0.0, self._clock.now() - self._started_at_s)
        applied = min(
            self.received_lsn,
            self._applied_lsn
            + int(elapsed * self.apply_rate_lsn_per_s),
        )
        if (
            self._read_recovers_at_s is not None
            and self._clock.now() >= self._read_recovers_at_s
        ):
            read_p99 = self._read_p99_ms
        else:
            read_p99 = self._slow_read_p99_ms
        return ReplicaProbe(
            cluster_id=cluster_id,
            applied_lsn=applied,
            received_lsn=self.received_lsn,
            apply_rate_lsn_per_s=self.apply_rate_lsn_per_s,
            read_p99_ms=read_p99,
            observed_at_s=self._clock.now(),
            healthy=self.healthy,
        )


def make_authority(
    max_lsn: int = 100,
) -> tuple[WriteAuthority, DurableWriteLedger]:
    ledger = DurableWriteLedger()
    authority = WriteAuthority(ledger)
    authority.grant_initial("primary-a", epoch=1)
    for lsn in (10, 30, 70, max_lsn):
        accepted = authority.acknowledge(
            AcknowledgedWrite(
                lsn=lsn,
                write_id=f"write-{lsn}",
                cluster_id="primary-a",
                epoch=1,
                acknowledged_at_s=90.0 + lsn / 100,
            ),
            "primary-a",
            1,
        )
        assert accepted
    return authority, ledger


class FailoverControllerTests(unittest.TestCase):
    def test_takeover_preserves_acknowledged_writes_and_blocks_old_writer(
        self,
    ) -> None:
        clock = FakeClock()
        sleeper = FakeSleeper(clock)
        authority, ledger = make_authority()
        replica = FakeReplica(clock)
        controller = FailoverController(
            authority, replica.probe, clock=clock, sleeper=sleeper
        )

        result = controller.takeover("standby-b")

        self.assertTrue(result.success, result.reason)
        self.assertEqual(FailoverState.COMPLETE, controller.state)
        self.assertEqual(100, result.target_lsn)
        self.assertEqual(100, result.standby_applied_lsn)
        self.assertEqual(0, result.lost_acknowledged_writes)
        self.assertEqual(0, result.dual_primary_writes)
        self.assertLessEqual(result.duration_s, 15.0)
        self.assertLessEqual(result.write_rejection_s, 8.0)
        self.assertLessEqual(result.read_p99_ms or 0, 200.0)
        self.assertEqual("standby-b", authority.writable_cluster)

        stale_epoch = result.epoch - 1
        accepted = authority.acknowledge(
            AcknowledgedWrite(
                lsn=101,
                write_id="zombie-write",
                cluster_id="primary-a",
                epoch=stale_epoch,
                acknowledged_at_s=clock.now(),
            ),
            "primary-a",
            stale_epoch,
        )
        self.assertFalse(accepted)
        self.assertEqual(1, authority.blocked_stale_writes)
        self.assertEqual(100, ledger.high_watermark)
        self.assertEqual(0, authority.successful_stale_writes)

        accepted = authority.acknowledge(
            AcknowledgedWrite(
                lsn=101,
                write_id="new-write",
                cluster_id="standby-b",
                epoch=result.epoch,
                acknowledged_at_s=clock.now(),
            ),
            "standby-b",
            result.epoch,
        )
        self.assertTrue(accepted)
        self.assertEqual(101, ledger.high_watermark)

    def test_missing_wal_fails_closed_without_promotion(self) -> None:
        clock = FakeClock()
        authority, _ = make_authority(max_lsn=200)
        replica = FakeReplica(clock, applied_lsn=80, received_lsn=90)
        controller = FailoverController(
            authority,
            replica.probe,
            clock=clock,
            sleeper=FakeSleeper(clock),
        )

        result = controller.takeover("standby-b")

        self.assertFalse(result.success)
        self.assertEqual(FailoverState.ABORTED, result.state)
        self.assertIsNone(authority.writable_cluster)
        self.assertEqual(0, result.lost_acknowledged_writes)
        self.assertEqual(0, result.dual_primary_writes)
        self.assertIn("not received", result.reason)

    def test_predicted_catchup_over_eight_seconds_is_rejected(self) -> None:
        clock = FakeClock()
        authority, _ = make_authority(max_lsn=200)
        replica = FakeReplica(
            clock,
            applied_lsn=0,
            received_lsn=250,
            apply_rate_lsn_per_s=20.0,
        )
        controller = FailoverController(
            authority,
            replica.probe,
            clock=clock,
            sleeper=FakeSleeper(clock),
        )

        result = controller.takeover("standby-b")

        self.assertFalse(result.success)
        self.assertIsNone(authority.writable_cluster)
        self.assertLessEqual(result.write_rejection_s, 8.0)
        self.assertIn("write rejection window", result.reason)

    def test_read_slo_is_verified_after_promotion(self) -> None:
        clock = FakeClock()
        authority, _ = make_authority()
        replica = FakeReplica(
            clock,
            read_p99_ms=260.0,
            read_recovers_at_s=103.0,
        )
        controller = FailoverController(
            authority,
            replica.probe,
            config=FailoverConfig(poll_interval_s=0.05),
            clock=clock,
            sleeper=FakeSleeper(clock),
        )

        result = controller.takeover("standby-b")

        self.assertTrue(result.success, result.reason)
        self.assertLessEqual(result.read_p99_ms or 0, 200.0)
        self.assertLessEqual(result.duration_s, 15.0)
        self.assertLessEqual(result.write_rejection_s, 8.0)
        self.assertEqual(120.0, result.read_p99_ms)


if __name__ == "__main__":
    unittest.main()
