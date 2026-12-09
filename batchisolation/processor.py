"""End-to-end processing pipeline tying isolation, retransmit and dedupe.

The processor treats corruption as a normal, recoverable event:

1. decode the batch, recovering every healthy block immediately;
2. deliver healthy messages through the transactional dedupe log
   (zero loss / zero duplicate side effects, including across restarts);
3. enqueue only the damaged blocks for selective retransmission, governed
   by the bounded retry queue;
4. merge repair batches when they arrive and deliver the recovered messages.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from .batch import BatchReadResult, decode_batch, merge_repair
from .dedup import DeliverySink, DedupeLog
from .retry import RetryPolicy, RetryQueue


@dataclass(slots=True)
class ProcessOutcome:
    """Result of feeding one wire batch to the processor."""

    batch_id: str
    delivered: int = 0
    duplicates: int = 0
    pending_repair: list[int] = field(default_factory=list)
    manifest_failed: bool = False
    repair_requested: bool = False

    @property
    def healthy_fully_delivered(self) -> bool:
        """True when every message that survived the wire is durably stored."""
        return not self.manifest_failed


class BatchProcessor:
    """Orchestrates decode, exactly-once delivery and selective retransmit."""

    def __init__(
        self,
        dedupe: DedupeLog,
        sink: DeliverySink,
        *,
        retry_policy: RetryPolicy | None = None,
        max_pending: int = 1024,
        clock=None,
        rng=None,
    ) -> None:
        self.dedupe = dedupe
        self.sink = sink
        self.retry_queue = RetryQueue(
            policy=retry_policy or RetryPolicy(),
            max_pending=max_pending,
            clock=clock,
            rng=rng,
        )
        self._pending_batches: dict[str, BatchReadResult] = {}
        self._recover_pending()

    def _recover_pending(self) -> None:
        """Rebuild repair state that was persisted before a restart."""
        for batch_id, (block_size, blocks) in (
            self.dedupe.load_pending_blocks().items()
        ):
            snapshot = BatchReadResult.pending_snapshot(
                batch_id=batch_id,
                block_ids=blocks,
                block_size=block_size,
            )
            self._pending_batches[batch_id] = snapshot
            self.retry_queue.request(batch_id, snapshot.corrupted_block_indices)

    def _persist_pending(self, result: BatchReadResult) -> None:
        if result.fully_recovered:
            self.dedupe.clear_pending_repair(result.batch_id)
            return
        damaged = {
            index: block.message_ids
            for index, block in result.blocks.items()
            if not block.ok
        }
        self.dedupe.save_pending_blocks(
            result.batch_id, result.block_size, damaged
        )

    def _deliver_healthy(self, result: BatchReadResult) -> tuple[int, int]:
        report = self.dedupe.deliver_batch(result.healthy_messages, self.sink)
        return report.delivered, report.duplicates

    def handle_batch(self, wire: bytes) -> ProcessOutcome:
        """Process an initial batch, isolating corruption locally."""
        result = decode_batch(wire)
        if not result.manifest_ok:
            # Nothing can be attributed safely; caller must re-send the batch.
            return ProcessOutcome(
                batch_id="",
                manifest_failed=True,
                repair_requested=False,
            )

        delivered, duplicates = self._deliver_healthy(result)
        outcome = ProcessOutcome(
            batch_id=result.batch_id,
            delivered=delivered,
            duplicates=duplicates,
            pending_repair=result.corrupted_block_indices,
        )

        if result.fully_recovered:
            self.retry_queue.record_success(result.batch_id)
            self._pending_batches.pop(result.batch_id, None)
            self.dedupe.clear_pending_repair(result.batch_id)
            return outcome

        self._pending_batches[result.batch_id] = result
        self._persist_pending(result)
        self.retry_queue.request(result.batch_id, result.corrupted_block_indices)
        outcome.repair_requested = True
        return outcome

    def handle_repair(self, repair_wire: bytes) -> ProcessOutcome:
        """Apply a selective repair batch and deliver the recovered blocks."""
        repair = decode_batch(repair_wire)
        if not repair.manifest_ok:
            return ProcessOutcome(
                batch_id="",
                manifest_failed=True,
                repair_requested=True,
            )
        original = self._pending_batches.get(repair.batch_id)
        if original is None:
            # Restart or duplicate repair: treat as a standalone deliverable.
            merged = repair
        else:
            merged = merge_repair(original, repair)

        delivered, duplicates = self._deliver_healthy(merged)
        outcome = ProcessOutcome(
            batch_id=merged.batch_id,
            delivered=delivered,
            duplicates=duplicates,
            pending_repair=merged.corrupted_block_indices,
        )

        if merged.fully_recovered:
            self.retry_queue.record_success(merged.batch_id)
            self._pending_batches.pop(merged.batch_id, None)
            self.dedupe.clear_pending_repair(merged.batch_id)
        else:
            self._pending_batches[merged.batch_id] = merged
            self._persist_pending(merged)
            self.retry_queue.request(
                merged.batch_id, merged.corrupted_block_indices
            )
            outcome.repair_requested = True
        return outcome

    def pending_repair(self) -> dict[str, list[int]]:
        """Snapshot of batches still waiting for repair (for restart replay)."""
        return {
            batch_id: result.corrupted_block_indices
            for batch_id, result in self._pending_batches.items()
        }
