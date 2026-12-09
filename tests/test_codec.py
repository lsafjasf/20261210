from __future__ import annotations

import random
import unittest

from rlebudget import (
    BudgetExceededError,
    MalformedRleError,
    StreamBudget,
    TruncatedRleError,
    decode_rle,
    encode_rle,
)


class WireFormatTests(unittest.TestCase):
    def test_canonical_records_and_terminator(self) -> None:
        self.assertEqual(encode_rle(b""), b"\x00")
        self.assertEqual(encode_rle(b"A"), b"\x01A\x00")
        self.assertEqual(encode_rle(b"AAA"), b"\x03A\x00")
        self.assertEqual(encode_rle(b"A" * 255), b"\xffA\x00")
        self.assertEqual(encode_rle(b"A" * 256), b"\xffA\x01A\x00")
        self.assertEqual(
            encode_rle(b"AB"),
            b"\x01A\x01B\x00",
        )

    def test_roundtrip_boundary_runs(self) -> None:
        lengths = [0, 1, 2, 127, 128, 254, 255, 256, 257, 510, 511, 512, 10000]
        for length in lengths:
            with self.subTest(length=length):
                raw = bytes((index * 37 + length) & 0xFF for index in range(length))
                wire = encode_rle(raw)
                self.assertEqual(decode_rle(wire, StreamBudget(128, 1)), raw)

    def test_all_byte_values_and_random_corpora(self) -> None:
        corpora = [
            bytes(range(256)),
            bytes(range(256)) * 7,
            b"\x00" * 1000,
            b"\xff" * 1000,
            b"".join(bytes([value]) * ((value % 251) + 1) for value in range(256)),
        ]
        rng = random.Random(20261210)
        for seed in range(24):
            size = rng.randrange(0, 5000)
            mode = seed % 4
            if mode == 0:
                corpus = bytes(rng.randrange(256) for _ in range(size))
            elif mode == 1:
                corpus = bytes(rng.choice([0, 1, 0xFF, 0x41]) for _ in range(size))
            elif mode == 2:
                corpus = (b"rle-budget-" * (size // 11 + 1))[:size]
            else:
                corpus = bytes((i * 131 + seed) & 0xFF for i in range(size))
            corpora.append(corpus)

        budget = StreamBudget(max_expansion_ratio=128, max_terminator_length=8)
        for index, raw in enumerate(corpora):
            with self.subTest(corpus=index, size=len(raw)):
                wire = encode_rle(raw)
                self.assertEqual(decode_rle(wire, budget), raw)

    def test_terminator_run_is_preserved_and_bounded(self) -> None:
        for run_length in range(1, 9):
            wire = encode_rle(b"payload", terminator_length=run_length)
            budget = StreamBudget(None, run_length)
            self.assertEqual(decode_rle(wire, budget), b"payload")
            stats_wire = wire
            self.assertEqual(wire[-run_length:], b"\x00" * run_length)

        wire = encode_rle(b"payload", terminator_length=4)
        with self.assertRaises(BudgetExceededError) as caught:
            decode_rle(wire, StreamBudget(None, 3))
        error = caught.exception
        self.assertEqual(error.reason, "terminator_length")
        self.assertEqual(error.actual, 4)
        self.assertEqual(error.limit, 3)
        self.assertEqual(error.offset, len(wire) - 4)
        self.assertEqual(error.code, "BUDGET_TERMINATOR_LENGTH_EXCEEDED")


class MalformedStreamTests(unittest.TestCase):
    def test_truncated_records(self) -> None:
        with self.assertRaises(TruncatedRleError):
            decode_rle(b"\x01")
        with self.assertRaises(TruncatedRleError):
            decode_rle(b"\x01A")
        with self.assertRaises(TruncatedRleError):
            decode_rle(b"\xffA\x01")

    def test_bytes_after_terminator(self) -> None:
        with self.assertRaises(MalformedRleError) as caught:
            decode_rle(b"\x01A\x00X")
        self.assertEqual(caught.exception.code, "RLE_MALFORMED")
        self.assertEqual(caught.exception.offset, 3)

        with self.assertRaises(MalformedRleError) as caught:
            decode_rle(b"\x00\x01")
        self.assertEqual(caught.exception.offset, 1)

    def test_repeated_terminator_without_budget_is_strict(self) -> None:
        with self.assertRaises(BudgetExceededError) as caught:
            decode_rle(b"\x00\x00")
        self.assertEqual(caught.exception.reason, "terminator_length")
        self.assertEqual(caught.exception.limit, 1)


if __name__ == "__main__":
    unittest.main()
