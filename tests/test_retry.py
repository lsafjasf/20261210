import random
import unittest

from batchisolation.retry import (
    CircuitOpenError,
    RetryDecision,
    RetryPolicy,
    RetryQueue,
)


class FakeClock:
    def __init__(self) -> None:
        self.value = 1000.0

    def __call__(self) -> float:
        return self.value

    def advance(self, seconds: float) -> None:
        self.value += seconds


class RetryPolicyTests(unittest.TestCase):
    def test_backoff_is_exponential_and_capped(self) -> None:
        policy = RetryPolicy(
            base_delay=0.1, max_delay=1.0, multiplier=2.0, jitter=0.0
        )
        self.assertEqual(policy.backoff_delay(1), 0.0)
        self.assertAlmostEqual(policy.backoff_delay(2), 0.1)
        self.assertAlmostEqual(policy.backoff_delay(3), 0.2)
        self.assertAlmostEqual(policy.backoff_delay(4), 0.4)
        self.assertAlmostEqual(policy.backoff_delay(5), 0.8)
        self.assertAlmostEqual(policy.backoff_delay(6), 1.0)

    def test_jitter_stays_bounded(self) -> None:
        policy = RetryPolicy(base_delay=1.0, max_delay=1.0, jitter=0.25)
        rng = random.Random(7)
        for _ in range(50):
            delay = policy.backoff_delay(2, rng)
            self.assertGreaterEqual(delay, 0.75)
            self.assertLessEqual(delay, 1.25)

    def test_attempt_cap_gives_up(self) -> None:
        policy = RetryPolicy(max_attempts=3)
        self.assertEqual(policy.decide(1), RetryDecision.RETRY)
        self.assertEqual(policy.decide(2), RetryDecision.RETRY)
        self.assertEqual(policy.decide(3), RetryDecision.GIVE_UP)


class RetryQueueTests(unittest.TestCase):
    def setUp(self) -> None:
        self.clock = FakeClock()
        self.queue = RetryQueue(
            policy=RetryPolicy(
                max_attempts=4,
                base_delay=0.01,
                failure_threshold=3,
                recovery_delay=10.0,
                jitter=0.0,
            ),
            max_pending=2,
            clock=self.clock,
            rng=random.Random(1),
        )

    def test_duplicate_requests_merge_instead_of_amplifying(self) -> None:
        self.assertTrue(self.queue.request("b1", [0]))
        self.assertFalse(self.queue.request("b1", [2]))
        self.assertFalse(self.queue.request("b1", [0, 4]))
        self.assertEqual(self.queue.pending, 1)
        self.assertEqual(self.queue.drain(), [("b1", (0, 2, 4))])

    def test_bounded_queue_rejects_overflow(self) -> None:
        self.queue.request("b1", [0])
        self.queue.request("b2", [1])
        with self.assertRaises(CircuitOpenError):
            self.queue.request("b3", [2])

    def test_circuit_opens_after_consecutive_failures_then_half_opens(self) -> None:
        self.queue.request("b1", [0])
        for _ in range(3):
            self.queue.record_failure("b1")
        with self.assertRaises(CircuitOpenError):
            self.queue.request("b2", [1])

        self.clock.advance(11.0)
        # Recovery window elapsed: one trial is allowed through.
        self.assertTrue(self.queue.request("b2", [1]))

    def test_give_up_removes_poison_batch(self) -> None:
        self.queue.request("b1", [0])
        decisions = []
        for _ in range(4):
            decision, _ = self.queue.next_delay("b1")
            decisions.append(decision)
        self.assertEqual(decisions[-1], RetryDecision.GIVE_UP)
        self.assertEqual(self.queue.pending, 0)

    def test_success_resets_failure_streak(self) -> None:
        self.queue.request("b1", [0])
        self.queue.record_failure("b1")
        self.queue.record_failure("b1")
        self.queue.record_success("b1")
        self.queue.request("b2", [1])
        self.queue.record_failure("b2")
        self.assertFalse(self.queue.circuit_open)


if __name__ == "__main__":
    unittest.main()
