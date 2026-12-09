from __future__ import annotations

import random
import time
import unittest

from rlebudget import BudgetExceededError, StreamBudget, decode_rle, encode_rle


class BudgetCampaignTests(unittest.TestCase):
    def test_one_hundred_legal_streams_restore_exactly(self) -> None:
        rng = random.Random(40052)
        total = 100
        restored = 0
        for index in range(total):
            pattern = index % 5
            size = rng.randrange(0, 20000)
            if pattern == 0:
                raw = bytes(rng.randrange(256) for _ in range(size))
            elif pattern == 1:
                raw = bytes(rng.choice([0, 1, 0x5A, 0xFF]) for _ in range(size))
            elif pattern == 2:
                raw = (b"budgeted-rle-stream-" * (size // 20 + 1))[:size]
            elif pattern == 3:
                symbol = rng.randrange(256)
                raw = bytes([symbol]) * size
            else:
                raw = bytes((i * 17 + index) & 0xFF for i in range(size))

            terminator_length = rng.randrange(1, 9)
            wire = encode_rle(raw, terminator_length=terminator_length)
            budget = StreamBudget(
                max_expansion_ratio=128,
                max_terminator_length=terminator_length,
            )
            decoded = decode_rle(wire, budget)
            self.assertEqual(decoded, raw, msg=f"legal stream {index} mismatched")
            restored += 1

        self.assertEqual((restored, total), (100, 100))

    def test_one_hundred_budget_violations_are_detected(self) -> None:
        rng = random.Random(40053)
        total = 100
        detected = 0
        ratio_trials = 50
        terminator_trials = total - ratio_trials

        for index in range(ratio_trials):
            run_length = rng.randrange(2000, 120000)
            symbol = rng.randrange(256)
            wire = encode_rle(bytes([symbol]) * run_length)
            ratio_limit = rng.choice([1, 2, 4, 8, 16, 32, 64, 96, 110, 120])
            budget = StreamBudget(ratio_limit, max_terminator_length=32)
            with self.assertRaises(BudgetExceededError) as context:
                decode_rle(wire, budget)
            error = context.exception
            self.assertEqual(error.reason, "expansion_ratio")
            self.assertEqual(error.code, "BUDGET_EXPANSION_RATIO_EXCEEDED")
            self.assertGreater(error.actual, ratio_limit)
            detected += 1

        for index in range(terminator_trials):
            payload = bytes(rng.randrange(256) for _ in range(rng.randrange(0, 500)))
            limit = rng.randrange(1, 17)
            actual = limit + rng.randrange(1, 32)
            wire = encode_rle(payload, terminator_length=actual)
            budget = StreamBudget(128, limit)
            with self.assertRaises(BudgetExceededError) as context:
                decode_rle(wire, budget)
            error = context.exception
            self.assertEqual(error.reason, "terminator_length")
            self.assertEqual((error.actual, error.limit), (limit + 1, limit))
            self.assertEqual(error.offset, len(wire) - actual)
            detected += 1

        self.assertEqual((detected, total), (100, 100))

    def test_simultaneous_limits_are_independently_configurable(self) -> None:
        legal = encode_rle(b"same" * 1000, terminator_length=2)
        self.assertEqual(
            decode_rle(legal, StreamBudget(max_expansion_ratio=128, max_terminator_length=2)),
            b"same" * 1000,
        )

        ratio_bad = encode_rle(b"A" * 100000, terminator_length=1)
        with self.assertRaises(BudgetExceededError) as ratio_context:
            decode_rle(ratio_bad, StreamBudget(64, 8))
        self.assertEqual(ratio_context.exception.reason, "expansion_ratio")

        terminator_bad = encode_rle(b"abc", terminator_length=10)
        with self.assertRaises(BudgetExceededError) as term_context:
            decode_rle(terminator_bad, StreamBudget(128, 4))
        self.assertEqual(term_context.exception.reason, "terminator_length")

    def test_budget_validation(self) -> None:
        with self.assertRaises(ValueError):
            StreamBudget(0, 1)
        with self.assertRaises(ValueError):
            StreamBudget(128, -1)
        with self.assertRaises(TypeError):
            StreamBudget("too-many", 1)  # type: ignore[arg-type]
        rational = StreamBudget((128, 3), 1)
        self.assertEqual(rational.output_ceiling(3), 128)
        self.assertEqual(rational.output_ceiling(4), 170)

    def test_terminator_flood_stops_at_first_over_limit_marker(self) -> None:
        flood = b"\x00" * 2_000_000
        started = time.perf_counter()
        with self.assertRaises(BudgetExceededError) as context:
            decode_rle(flood, StreamBudget(max_expansion_ratio=None,
                                          max_terminator_length=8))
        elapsed_ms = (time.perf_counter() - started) * 1000
        error = context.exception
        self.assertEqual(error.reason, "terminator_length")
        self.assertEqual((error.actual, error.limit), (9, 8))
        self.assertEqual(error.offset, 0)
        self.assertLess(elapsed_ms, 250.0)


if __name__ == "__main__":
    unittest.main()
