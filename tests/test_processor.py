import os
import tempfile
import unittest

from batchisolation.batch import BatchWriter
from batchisolation.dedup import DedupeLog, SqlitePayloadSink
from batchisolation.framing import FRAME_MAGIC
from batchisolation.processor import BatchProcessor
from batchisolation.retry import CircuitOpenError, RetryPolicy


def corrupt_block_frames(wire: bytearray, block_ordinals: list[int]) -> None:
    """Corrupt payload bytes of the given block-frame ordinals (0-based)."""
    positions, start = [], 0
    while True:
        idx = wire.find(FRAME_MAGIC, start)
        if idx < 0:
            break
        positions.append(idx)
        start = idx + 1
    # positions[0] is the manifest frame; block frames follow.
    for ordinal in block_ordinals:
        pos = positions[ordinal + 1]
        wire[pos + 13 + 2] ^= 0xA5


class ProcessorEndToEndTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmp.name, "proc.db")
        self.sink = SqlitePayloadSink()
        self.messages = [
            (f"m{i:03d}", (f"body-{i}-" * 10).encode()) for i in range(30)
        ]

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def _processor(self) -> BatchProcessor:
        return BatchProcessor(
            DedupeLog(self.db_path),
            self.sink,
            retry_policy=RetryPolicy(max_attempts=5, failure_threshold=20),
        )

    def _writer(self) -> BatchWriter:
        writer = BatchWriter(block_size=5)
        for message_id, payload in self.messages:
            writer.add(message_id, payload)
        return writer

    def test_healthy_messages_delivered_despite_multi_block_corruption(self) -> None:
        writer = self._writer()
        wire = bytearray(writer.build())
        corrupt_block_frames(wire, [0, 2, 4])  # blocks 0, 2, 4 of six

        processor = self._processor()
        outcome = processor.handle_batch(bytes(wire))
        self.assertEqual(outcome.pending_repair, [0, 2, 4])
        self.assertTrue(outcome.repair_requested)

        # All 15 healthy-block messages are already durable and unmodified.
        original = dict(self.messages)
        healthy_ids = {
            mid
            for block in (1, 3, 5)
            for mid, _ in self.messages[block * 5 : (block + 1) * 5]
        }
        for message_id in healthy_ids:
            self.assertEqual(
                processor.dedupe.get_payload(message_id), original[message_id]
            )

        repair = writer.retransmit(outcome.pending_repair)
        repaired = processor.handle_repair(repair)
        self.assertEqual(repaired.pending_repair, [])
        self.assertEqual(processor.dedupe.delivered_count(), len(self.messages))
        for message_id, payload in self.messages:
            self.assertEqual(
                processor.dedupe.get_payload(message_id), payload
            )
        processor.dedupe.close()

    def test_repair_storm_creates_no_duplicate_side_effects(self) -> None:
        writer = self._writer()
        wire = bytearray(writer.build())
        corrupt_block_frames(wire, [1])

        processor = self._processor()
        first = processor.handle_batch(bytes(wire))

        # Same repair delivered many times (retry storm / duplicate acks).
        repair = writer.retransmit(first.pending_repair)
        for _ in range(10):
            processor.handle_repair(repair)

        self.assertEqual(processor.dedupe.delivered_count(), len(self.messages))
        self.assertEqual(processor.retry_queue.pending, 0)

        # Replaying the whole original batch also yields zero duplicates.
        replay = processor.handle_batch(writer.build())
        self.assertEqual(replay.delivered, 0)
        self.assertEqual(replay.duplicates, len(self.messages))
        processor.dedupe.close()

    def test_restart_between_failure_and_repair_loses_nothing(self) -> None:
        writer = self._writer()
        wire = bytearray(writer.build())
        corrupt_block_frames(wire, [0, 3])

        processor = self._processor()
        outcome = processor.handle_batch(bytes(wire))
        pending = processor.pending_repair()
        healthy_before = processor.dedupe.delivered_count()
        processor.dedupe.close()

        # Process restarts: reopen durable state, rebuild repair plan from the
        # persisted snapshot, then receive the selective repair.
        restarted = self._processor()
        self.assertEqual(
            restarted.dedupe.delivered_count(), healthy_before
        )
        repair_wire = writer.retransmit(pending[outcome.batch_id])
        repaired = restarted.handle_repair(repair_wire)
        self.assertEqual(repaired.pending_repair, [])
        self.assertEqual(
            restarted.dedupe.delivered_count(), len(self.messages)
        )
        for message_id, payload in self.messages:
            self.assertEqual(
                restarted.dedupe.get_payload(message_id), payload
            )
        restarted.dedupe.close()

    def test_restart_with_full_replay_is_exactly_once(self) -> None:
        writer = self._writer()
        processor = self._processor()
        processor.handle_batch(writer.build())
        processor.dedupe.close()

        restarted = self._processor()
        outcome = restarted.handle_batch(writer.build())
        self.assertEqual(outcome.delivered, 0)
        self.assertEqual(outcome.duplicates, len(self.messages))
        restarted.dedupe.close()

    def test_retry_queue_is_bounded_under_repair_storm(self) -> None:
        processor = BatchProcessor(
            DedupeLog(self.db_path),
            self.sink,
            retry_policy=RetryPolicy(
                max_attempts=5, failure_threshold=100, recovery_delay=60
            ),
            max_pending=3,
        )
        # Four distinct corrupted batches exceed the queue capacity.
        wires = []
        for batch_index in range(4):
            writer = BatchWriter(block_size=5, batch_id=f"storm-{batch_index}")
            for message_id, payload in self.messages:
                writer.add(f"{batch_index}:{message_id}", payload)
            wire = bytearray(writer.build())
            corrupt_block_frames(wire, [0])
            wires.append((writer, bytes(wire)))

        for index, (_, wire) in enumerate(wires[:3]):
            outcome = processor.handle_batch(wire)
            self.assertTrue(outcome.repair_requested)
        with self.assertRaises(CircuitOpenError):
            processor.handle_batch(wires[3][1])
        self.assertEqual(processor.retry_queue.pending, 3)

        # Repairing one batch frees a slot without any duplicate delivery.
        first_writer, first_wire = wires[0]
        first_result = processor.handle_batch(first_wire)
        repair = first_writer.retransmit(first_result.pending_repair)
        processor.handle_repair(repair)
        self.assertEqual(processor.retry_queue.pending, 2)
        self.assertEqual(
            processor.dedupe.get_payload("0:m000"), self.messages[0][1]
        )
        processor.dedupe.close()


if __name__ == "__main__":
    unittest.main()
