"""Regression guard for the >=80% recovery throughput requirement.

The benchmark script prints human-readable numbers; this test makes the
gate executable in CI by comparing per-message decode throughput of the
isolated pipeline before and after multi-block corruption.
"""

import time
import unittest

from batchisolation.batch import BatchWriter, decode_batch
from batchisolation.framing import FRAME_MAGIC


def _build(count: int, block_size: int) -> bytes:
    writer = BatchWriter(block_size=block_size, level=6)
    for index in range(count):
        writer.add(
            f"evt-{index:08d}",
            (
                f'{{"ts":{index},"service":"svc-{index % 5}",'
                f'"msg":"action {index} code {index % 17}"}}'
            ).encode(),
        )
    return writer.build()


def _corrupt(wire: bytes, block_ordinals: list[int]) -> bytes:
    buffer = bytearray(wire)
    positions, start = [], 0
    while True:
        index = buffer.find(FRAME_MAGIC, start)
        if index < 0:
            break
        positions.append(index)
        start = index + 1
    for ordinal in block_ordinals:
        buffer[positions[ordinal + 1] + 13] ^= 0xFF
    return bytes(buffer)


def _per_message_throughput(wire: bytes, expected: int, rounds: int) -> float:
    best = float("inf")
    for _ in range(rounds):
        start = time.perf_counter()
        result = decode_batch(wire)
        elapsed = time.perf_counter() - start
        assert len(result.healthy_messages) == expected
        best = min(best, elapsed / expected)
    return 1.0 / best  # messages per second, best-case to remove noise


class ThroughputGateTests(unittest.TestCase):
    def test_recovery_throughput_retains_at_least_80_percent(self) -> None:
        count, block_size = 2000, 32
        clean = _build(count, block_size)
        block_count = (count + block_size - 1) // block_size
        ordinals = list(range(0, block_count, block_count // 5))[:5]
        damaged = _corrupt(clean, ordinals)
        healthy_expected = count - len(ordinals) * block_size

        clean_tput = _per_message_throughput(clean, count, rounds=15)
        recovery_tput = _per_message_throughput(
            damaged, healthy_expected, rounds=15
        )
        retention = recovery_tput / clean_tput
        self.assertGreaterEqual(
            retention,
            0.80,
            f"recovery retention {retention:.2f} below 0.80 gate",
        )


if __name__ == "__main__":
    unittest.main()
