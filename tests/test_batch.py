import unittest
import zlib

from batchisolation.batch import BatchWriter, decode_batch, merge_repair
from batchisolation.framing import FRAME_MAGIC


def make_messages(count: int) -> list[tuple[str, bytes]]:
    return [
        (f"msg-{i:04d}", (f"order-{i}-" * 12).encode()) for i in range(count)
    ]


def block_frame_positions(wire: bytes) -> list[int]:
    positions, start = [], 0
    while True:
        idx = wire.find(FRAME_MAGIC, start)
        if idx < 0:
            return positions
        positions.append(idx)
        start = idx + 1


class BatchIsolationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.messages = make_messages(40)
        self.writer = BatchWriter(block_size=8)
        for message_id, payload in self.messages:
            self.writer.add(message_id, payload)
        self.wire = bytearray(self.writer.build())

    def test_clean_batch_full_recovery(self) -> None:
        result = decode_batch(bytes(self.wire))
        self.assertTrue(result.manifest_ok)
        self.assertTrue(result.fully_recovered)
        self.assertEqual(
            [mid for mid, _ in result.healthy_messages],
            [mid for mid, _ in self.messages],
        )

    def test_multi_block_corruption_zero_healthy_loss(self) -> None:
        positions = block_frame_positions(self.wire)
        # Positions: manifest, block 0..4. Corrupt blocks 0, 2 and 4.
        for frame_pos in (positions[1], positions[3], positions[5]):
            self.wire[frame_pos + 13 + 3] ^= 0x5C
        result = decode_batch(bytes(self.wire))
        damaged = result.corrupted_block_indices
        self.assertEqual(damaged, [0, 2, 4])

        healthy_ids = {mid for mid, _ in result.healthy_messages}
        expected_healthy = {
            mid
            for block_index in (1, 3)
            for mid, _ in self.messages[block_index * 8 : (block_index + 1) * 8]
        }
        self.assertEqual(healthy_ids, expected_healthy)
        # Payloads of healthy messages remain byte-identical.
        original = dict(self.messages)
        for message_id, payload in result.healthy_messages:
            self.assertEqual(payload, original[message_id])

    def test_selective_retransmit_restores_everything(self) -> None:
        positions = block_frame_positions(self.wire)
        self.wire[positions[2] + 13] ^= 0xFF
        first = decode_batch(bytes(self.wire))
        self.assertEqual(first.corrupted_block_indices, [1])

        repair_wire = self.writer.retransmit(first.corrupted_block_indices)
        repair = decode_batch(repair_wire)
        self.assertTrue(repair.fully_recovered)
        self.assertEqual(repair.repair_of, [1])
        self.assertTrue(repair.blocks[1].ok)
        self.assertEqual(repair.failed_carried_indices, [])

        merged = merge_repair(first, repair)
        self.assertTrue(merged.fully_recovered)
        recovered = dict(merged.healthy_messages)
        self.assertEqual(set(recovered), set(dict(self.messages)))
        for message_id, payload in self.messages:
            self.assertEqual(recovered[message_id], payload)

    def test_repeated_repairs_are_idempotent(self) -> None:
        positions = block_frame_positions(self.wire)
        self.wire[positions[4] + 13 + 1] ^= 0x0F
        first = decode_batch(bytes(self.wire))
        repair = decode_batch(
            self.writer.retransmit(first.corrupted_block_indices)
        )
        merged_once = merge_repair(first, repair)
        merged_twice = merge_repair(merged_once, repair)
        self.assertTrue(merged_twice.fully_recovered)
        self.assertEqual(
            merged_twice.healthy_messages, merged_once.healthy_messages
        )

    def test_foreign_repair_is_rejected(self) -> None:
        first = decode_batch(bytes(self.wire))
        other = BatchWriter(block_size=8)
        other.add("x", b"y")
        foreign = decode_batch(other.build())
        with self.assertRaises(ValueError):
            merge_repair(first, foreign)

    def test_manifest_corruption_requires_full_retransmit(self) -> None:
        self.wire[4 + 13 + 2] ^= 0xFF  # inside manifest payload
        result = decode_batch(bytes(self.wire))
        self.assertFalse(result.manifest_ok)
        self.assertEqual(result.blocks, {})

        full = decode_batch(self.writer.build())
        self.assertTrue(full.fully_recovered)

    def test_inner_logical_corruption_is_caught_after_decompress(self) -> None:
        # Build a block whose CRC is valid but whose decompressed content is
        # tampered by re-compressing mutated bytes.
        writer = BatchWriter(block_size=2)
        writer.add("a", b"alpha")
        writer.add("b", b"bravo")
        raw = bytearray(writer.build())
        positions = block_frame_positions(raw)
        block_pos = positions[1]
        import struct

        length = struct.unpack_from(">I", raw, block_pos + 5)[0]
        payload = bytes(zlib.compress(b"garbage-not-the-real-entry"))
        raw[block_pos + 13 : block_pos + 13 + length] = payload
        struct.pack_into(">I", raw, block_pos + 5, len(payload))
        struct.pack_into(
            ">I", raw, block_pos + 9, zlib.crc32(payload)
        )
        result = decode_batch(bytes(raw[: block_pos + 13 + len(payload)]))
        self.assertFalse(result.blocks[0].ok)
        self.assertTrue(result.blocks[0].error.startswith("decode_error"))


if __name__ == "__main__":
    unittest.main()
