"""Independent compressed blocks with selective retransmission.

A batch of messages is partitioned into blocks of ``block_size`` messages.
Every block is compressed independently and framed separately, so a corrupt
block cannot reach its neighbours.  A manifest frame maps block indices to
the message identifiers they contain, which lets the reader ask for exactly
the damaged blocks instead of re-sending the whole batch.
"""

from __future__ import annotations

import json
import struct
import uuid
import zlib
from dataclasses import dataclass, field

from .framing import (
    BATCH_MAGIC,
    KIND_BLOCK,
    KIND_MANIFEST,
    Frame,
    encode_frame,
    parse_batch,
)

FORMAT_VERSION = 2


def _encode_message(message_id: str, payload: bytes) -> bytes:
    """Compact binary entry: id_len, id bytes, payload_len, payload bytes."""
    identifier = message_id.encode("utf-8")
    return (
        struct.pack(">I", len(identifier))
        + identifier
        + struct.pack(">I", len(payload))
        + payload
    )


def _decode_block(raw: bytes) -> list[tuple[str, bytes]]:
    """Decompress one block and decode its length-prefixed messages."""
    decompressed = zlib.decompress(raw)
    total = len(decompressed)
    messages: list[tuple[str, bytes]] = []
    cursor = 0
    while cursor < len(decompressed):
        if cursor + 4 > total:
            raise ValueError("truncated message id length")
        id_len = struct.unpack_from(">I", decompressed, cursor)[0]
        cursor += 4
        id_end = cursor + id_len
        if id_end + 4 > total:
            raise ValueError("truncated message id")
        message_id = decompressed[cursor:id_end].decode("utf-8")
        payload_len = struct.unpack_from(">I", decompressed, id_end)[0]
        cursor = id_end + 4
        payload_end = cursor + payload_len
        if payload_end > total:
            raise ValueError("truncated message payload")
        messages.append((message_id, decompressed[cursor:payload_end]))
        cursor = payload_end
    return messages


@dataclass(slots=True)
class BlockRecord:
    """Writer-side bookkeeping for one compressed block."""

    index: int
    message_ids: list[str]
    raw_messages: list[tuple[str, bytes]]


class BatchWriter:
    """Builds isolated, retransmittable compressed batches.

    The writer retains the original messages for the batch so that
    :meth:`retransmit` can rebuild any individual block.
    """

    def __init__(self, block_size: int = 32, level: int = 6, batch_id: str | None = None):
        if block_size < 1:
            raise ValueError("block_size must be positive")
        if not 1 <= level <= 9:
            raise ValueError("compression level must be between 1 and 9")
        self.block_size = block_size
        self.level = level
        self.batch_id = batch_id or uuid.uuid4().hex
        self._blocks: list[BlockRecord] = []

    def add(self, message_id: str, payload: bytes) -> None:
        if not self._blocks or len(self._blocks[-1].message_ids) >= self.block_size:
            self._blocks.append(
                BlockRecord(index=len(self._blocks), message_ids=[], raw_messages=[])
            )
        block = self._blocks[-1]
        block.message_ids.append(message_id)
        block.raw_messages.append((message_id, payload))

    def _compress_block(self, record: BlockRecord) -> bytes:
        compressor = zlib.compressobj(self.level)
        compressed = bytearray()
        for message_id, payload in record.raw_messages:
            entry = _encode_message(message_id, payload)
            compressed += compressor.compress(entry)
        compressed += compressor.flush()
        return bytes(compressed)

    def _manifest(self, repair_of: list[int] | None = None) -> dict:
        return {
            "v": FORMAT_VERSION,
            "batch_id": self.batch_id,
            "block_size": self.block_size,
            "repair_of": repair_of,
            "blocks": [
                {"index": record.index, "ids": record.message_ids}
                for record in self._blocks
            ],
        }

    def build(self) -> bytes:
        """Return the full batch wire bytes."""
        out = [BATCH_MAGIC, encode_frame(KIND_MANIFEST, json.dumps(
            self._manifest(), separators=(",", ":")).encode("utf-8"))]
        for record in self._blocks:
            out.append(encode_frame(KIND_BLOCK, self._compress_block(record)))
        return b"".join(out)

    def retransmit(self, block_indices: list[int]) -> bytes:
        """Rebuild only the requested blocks as a repair batch."""
        wanted = set(block_indices)
        unknown = sorted(i for i in wanted if i < 0 or i >= len(self._blocks))
        if unknown:
            raise ValueError(f"unknown block indices: {unknown}")
        manifest = self._manifest(repair_of=sorted(wanted))
        out = [
            BATCH_MAGIC,
            encode_frame(
                KIND_MANIFEST,
                json.dumps(manifest, separators=(",", ":")).encode("utf-8"),
            ),
        ]
        for record in self._blocks:
            if record.index in wanted:
                out.append(encode_frame(KIND_BLOCK, self._compress_block(record)))
        return b"".join(out)


@dataclass(slots=True)
class BlockOutcome:
    """Reader-side verdict for one manifest-declared block."""

    index: int
    message_ids: list[str]
    messages: list[tuple[str, bytes]] = field(default_factory=list)
    ok: bool = False
    error: str | None = None


@dataclass(slots=True)
class BatchReadResult:
    """Everything recovered from one batch, plus a precise repair list."""

    batch_id: str
    block_size: int
    repair_of: list[int] | None
    blocks: dict[int, BlockOutcome]
    manifest_ok: bool
    manifest_error: str | None

    @property
    def healthy_messages(self) -> list[tuple[str, bytes]]:
        """All messages from blocks that passed every validation layer."""
        out: list[tuple[str, bytes]] = []
        for index in sorted(self.blocks):
            block = self.blocks[index]
            if block.ok:
                out.extend(block.messages)
        return out

    @property
    def corrupted_block_indices(self) -> list[int]:
        """Blocks that must be retransmitted (damaged or absent)."""
        return sorted(
            index
            for index, block in self.blocks.items()
            if not block.ok
        )

    @property
    def fully_recovered(self) -> bool:
        if not self.manifest_ok:
            return False
        if self.repair_of is None:
            return not self.corrupted_block_indices
        # A repair batch only carries a subset of blocks; it is complete when
        # every block it actually carried decoded successfully.
        carried = set(self.repair_of)
        return all(
            block.ok
            for index, block in self.blocks.items()
            if index in carried
        )

    @property
    def failed_carried_indices(self) -> list[int]:
        """Damaged blocks within the carried subset of a repair batch."""
        if self.repair_of is None:
            return self.corrupted_block_indices
        carried = set(self.repair_of)
        return sorted(
            index
            for index, block in self.blocks.items()
            if index in carried and not block.ok
        )

    @classmethod
    def pending_snapshot(
        cls,
        batch_id: str,
        block_ids: dict[int, list[str]],
        block_size: int,
    ) -> "BatchReadResult":
        """Rebuild a not-yet-repaired view from persisted restart state.

        All declared blocks are marked as missing/failed so the next repair
        batch can replace them via :func:`merge_repair`.
        """
        blocks = {
            index: BlockOutcome(
                index=index,
                message_ids=ids,
                ok=False,
                error="block_missing",
            )
            for index, ids in block_ids.items()
        }
        return cls(
            batch_id=batch_id,
            block_size=block_size,
            repair_of=None,
            blocks=blocks,
            manifest_ok=True,
            manifest_error=None,
        )


def _frame_by_kind(frames: list[Frame]) -> tuple[Frame | None, list[Frame]]:
    manifest: Frame | None = None
    blocks: list[Frame] = []
    for frame in frames:
        if frame.kind == KIND_MANIFEST:
            manifest = frame
        elif frame.kind == KIND_BLOCK:
            blocks.append(frame)
    return manifest, blocks


def decode_batch(wire: bytes) -> BatchReadResult:
    """Decode a batch or repair batch without raising on corruption.

    Healthy blocks are always returned even when other blocks (or the
    manifest in a repair context) are damaged.  A damaged manifest leaves
    ``manifest_ok`` false and the caller must request a full retransmit.
    """
    frames = parse_batch(wire)
    manifest_frame, block_frames = _frame_by_kind(frames)

    if manifest_frame is None or not manifest_frame.ok:
        reason = (
            manifest_frame.status.value
            if manifest_frame is not None
            else "manifest_missing"
        )
        return BatchReadResult(
            batch_id="",
            block_size=0,
            repair_of=None,
            blocks={},
            manifest_ok=False,
            manifest_error=reason,
        )

    manifest = json.loads(manifest_frame.payload)
    batch_id = manifest["batch_id"]
    block_size = manifest["block_size"]
    repair_of = manifest.get("repair_of")

    # Map wire blocks back to their declared index via the manifest order.
    declared = {entry["index"]: entry["ids"] for entry in manifest["blocks"]}
    carried = sorted(declared) if repair_of is None else sorted(repair_of)
    outcomes: dict[int, BlockOutcome] = {
        index: BlockOutcome(index=index, message_ids=ids)
        for index, ids in declared.items()
    }

    for order, frame in enumerate(block_frames):
        if not frame.ok:
            # Repair batches only carry a subset of blocks; attribute the
            # failure by ordinal position among the carried block frames.
            if order < len(carried):
                outcomes[carried[order]].error = frame.status.value
            continue
        if order >= len(carried):
            continue
        index = carried[order]
        outcome = outcomes[index]
        try:
            messages = _decode_block(frame.payload)
        except (zlib.error, ValueError, json.JSONDecodeError) as exc:
            outcome.error = f"decode_error:{type(exc).__name__}"
            continue
        recovered_ids = [message_id for message_id, _ in messages]
        if recovered_ids != outcome.message_ids:
            outcome.error = "manifest_id_mismatch"
            continue
        outcome.messages = messages
        outcome.ok = True

    for outcome in outcomes.values():
        if not outcome.ok and outcome.error is None:
            outcome.error = "block_missing"

    return BatchReadResult(
        batch_id=batch_id,
        block_size=block_size,
        repair_of=repair_of,
        blocks=outcomes,
        manifest_ok=True,
        manifest_error=None,
    )


def merge_repair(original: BatchReadResult, repair: BatchReadResult) -> BatchReadResult:
    """Combine a first-pass result with a selective repair batch.

    Healthy blocks from the original read are preserved; repaired blocks
    replace the corresponding failed outcomes.  A repair for a different
    batch is rejected to keep the merged state internally consistent.
    """
    if not repair.manifest_ok:
        raise ValueError("repair batch manifest is unreadable")
    if repair.batch_id != original.batch_id:
        raise ValueError(
            f"repair batch id {repair.batch_id!r} does not match "
            f"{original.batch_id!r}"
        )
    merged = BatchReadResult(
        batch_id=original.batch_id,
        block_size=original.block_size,
        repair_of=None,
        blocks=dict(original.blocks),
        manifest_ok=True,
        manifest_error=None,
    )
    carried = set(repair.repair_of) if repair.repair_of is not None else set(
        repair.blocks
    )
    for index in sorted(carried):
        outcome = repair.blocks[index]
        existing = merged.blocks.get(index)
        if existing is None or outcome.ok:
            merged.blocks[index] = outcome
        elif not existing.ok and not outcome.ok:
            merged.blocks[index] = outcome
    return merged
