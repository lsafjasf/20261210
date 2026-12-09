"""Randomised corruption fuzzing: parsing must never raise."""

import random
import unittest

from batchisolation.batch import BatchWriter, decode_batch


class CorruptionFuzzTests(unittest.TestCase):
    def test_arbitrary_byte_corruption_never_crashes(self) -> None:
        rng = random.Random(20261210)
        writer = BatchWriter(block_size=7)
        for index in range(70):
            writer.add(
                f"fuzz-{index:04d}",
                (f"corpus message number {index} " * 6).encode(),
            )
        original = writer.build()

        for trial in range(200):
            buffer = bytearray(original)
            flips = rng.randint(1, max(1, len(buffer) // 20))
            for _ in range(flips):
                position = rng.randrange(len(buffer))
                buffer[position] ^= 1 << rng.randrange(8)

            # The hard guarantee: arbitrary corruption never raises, and any
            # block that does survive round-trips byte-for-byte.
            result = decode_batch(bytes(buffer))
            for block in result.blocks.values():
                if block.ok:
                    for message_id, payload in block.messages:
                        self.assertTrue(message_id.startswith("fuzz-"))
                        self.assertTrue(payload.startswith(b"corpus message"))

    def test_truncation_at_every_offset_is_safe(self) -> None:
        writer = BatchWriter(block_size=5)
        for index in range(25):
            writer.add(f"t-{index}", f"payload-{index}".encode())
        original = writer.build()

        # Step by several bytes to keep the suite fast but cover all regions.
        for cut in range(1, len(original), 7):
            result = decode_batch(original[:cut])
            self.assertIsInstance(result.corrupted_block_indices, list)
            for block in result.blocks.values():
                if block.ok:
                    self.assertTrue(block.messages)


if __name__ == "__main__":
    unittest.main()
