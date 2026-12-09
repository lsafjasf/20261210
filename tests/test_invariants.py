"""确定性定局协议的安全不变量测试。"""

import threading
import time
import unittest

from xctakeover import (
    Coordinator,
    CoordinatorGroup,
    CoordinatorQuorum,
    FenceError,
    Outcome,
    Participant,
)
from xctakeover.verification import check_global_invariants


def build_group(*, fail_prepare: set[str] | None = None, detect_ms: float = 5.0):
    fail_prepare = fail_prepare or set()
    participants = [
        Participant("a", fail_prepare="a" in fail_prepare),
        Participant("b", fail_prepare="b" in fail_prepare),
        Participant("c", fail_prepare="c" in fail_prepare),
    ]
    quorum = CoordinatorQuorum()
    quorum.bootstrap_leader(0)
    group = CoordinatorGroup(
        quorum, participants, detect_ms=detect_ms, election_ms=2.0
    )
    leader = Coordinator(0, quorum, participants)
    return participants, quorum, group, leader


class NormalPathTests(unittest.TestCase):
    def test_full_commit_and_effects_once(self):
        participants, quorum, _, leader = build_group()
        outcome = leader.run_two_phase_commit("t1", ["a", "b", "c"])
        self.assertIs(outcome, Outcome.COMMIT)
        self.assertTrue(all(p.effect_count() == 1 for p in participants))
        check_global_invariants(quorum, participants, expected_committed={"t1"})

    def test_no_vote_means_abort(self):
        participants, quorum, _, leader = build_group(fail_prepare={"b"})
        state = leader.begin_transaction("t1", ["a", "b", "c"])
        outcome = leader.prepare(state)
        self.assertIs(outcome, Outcome.ABORT)
        record = leader.commit_transaction(state, outcome)
        self.assertEqual(record["outcome"], Outcome.ABORT)
        self.assertEqual(sum(p.effect_count() for p in participants), 0)
        check_global_invariants(quorum, participants, expected_committed=set())


class TakeoverTests(unittest.TestCase):
    def test_prepared_undecided_gets_unique_commit(self):
        participants, quorum, group, leader = build_group()
        leader.run_two_phase_commit("done", ["a", "b", "c"])
        pending = leader.begin_transaction("pending", ["a", "b", "c"])
        leader.prepare(pending)

        group.crash_leader()
        result = group.failover(1)
        self.assertEqual(result["epoch"], 2)
        decision = quorum.decisions.get("pending")
        self.assertEqual(decision["outcome"], Outcome.COMMIT)
        check_global_invariants(
            quorum, participants, expected_committed={"done", "pending"}
        )

    def test_partial_vote_after_crash_resolves_abort(self):
        participants, quorum, group, leader = build_group()
        state = quorum.register("t1", ["a", "b", "c"], epoch=1)
        quorum.record_vote("t1", "a", True, epoch=1)
        quorum.record_vote("t1", "b", False, epoch=1)
        # c 永远来不及投票：崩溃时投票集合不完整。
        group.crash_leader()
        group.failover(1)
        self.assertEqual(quorum.decisions.get("t1")["outcome"], Outcome.ABORT)
        self.assertEqual(sum(p.effect_count() for p in participants), 0)

    def test_repeated_takeover_is_idempotent_and_deterministic(self):
        participants, quorum, group, leader = build_group()
        for i in range(10):
            state = leader.begin_transaction(f"t{i}", ["a", "b", "c"])
            leader.prepare(state)
        group.crash_leader()
        first = group.failover(1)
        snapshot = [dict(d) for d in quorum.decisions.items()]

        # 第二次接管（再次选举）不得产生新裁决或重复效果。
        group.crash_leader()
        second = group.failover(2)
        self.assertEqual(second["decisions"], [])
        self.assertEqual(
            [dict(d) for d in quorum.decisions.items()], snapshot
        )
        self.assertEqual(sum(p.effect_count() for p in participants), 30)
        check_global_invariants(
            quorum,
            participants,
            expected_committed={f"t{i}" for i in range(10)},
        )

    def test_stale_leader_is_fenced(self):
        participants, quorum, group, leader = build_group()
        state = leader.begin_transaction("t1", ["a", "b", "c"])
        leader.prepare(state)
        group.crash_leader()
        group.failover(1)

        stale = Coordinator(0, quorum, participants)
        with self.assertRaises(FenceError):
            stale.run_two_phase_commit("t2", ["a", "b", "c"])
        with self.assertRaises(FenceError):
            stale.takeover()

    def test_conflicting_decision_is_rejected(self):
        _, quorum, _, _ = build_group()
        quorum.decisions.write_if_absent("t1", Outcome.COMMIT, epoch=1)
        with self.assertRaises(RuntimeError):
            quorum.decisions.write_if_absent("t1", Outcome.ABORT, epoch=2)

    def test_participant_rejects_stale_epoch_decision(self):
        participant = Participant("a")
        self.assertTrue(participant.prepare("t1", epoch=2))
        with self.assertRaises(FenceError):
            participant.decide("t1", Outcome.COMMIT, epoch=1)
        # 合法 epoch 的决策正常生效且幂等。
        self.assertTrue(participant.decide("t1", Outcome.COMMIT, epoch=2))
        self.assertFalse(participant.decide("t1", Outcome.COMMIT, epoch=3))
        self.assertEqual(participant.effect_count(), 1)


class AdmissionTests(unittest.TestCase):
    def test_new_tx_waits_until_recovery_then_commits(self):
        participants, quorum, group, leader = build_group(detect_ms=10.0)
        state = leader.begin_transaction("t1", ["a", "b", "c"])
        leader.prepare(state)
        result = {}

        def worker():
            group.admit(timeout_s=5.0)
            successor = Coordinator(1, quorum, participants)
            result["outcome"] = successor.run_two_phase_commit(
                "new", ["a", "b", "c"]
            )

        thread = threading.Thread(target=worker)
        group.crash_leader()
        thread.start()
        group.failover(1)
        thread.join(timeout=6.0)
        self.assertIs(result["outcome"], Outcome.COMMIT)
        self.assertTrue(group.admission_open())

    def test_admission_timeout_raises(self):
        _, _, group, leader = build_group(detect_ms=10.0)
        state = leader.begin_transaction("t1", ["a", "b", "c"])
        leader.prepare(state)
        group.crash_leader()
        with self.assertRaises(Exception):
            group.admit(timeout_s=0.001)


if __name__ == "__main__":
    unittest.main(verbosity=2)
