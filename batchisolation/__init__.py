"""Batch compression with per-block decompression error isolation.

The package guarantees that corruption inside one compressed block of a
batch never discards the healthy blocks around it:

* :mod:`batchisolation.framing` defines the self-describing on-wire format
  with magic markers, length fields and CRC-32 checks so a reader can
  re-synchronise after an arbitrary byte-level corruption.
* :mod:`batchisolation.batch` groups messages into independent compressed
  blocks and turns a partial failure into a selective retransmission request.
* :mod:`batchisolation.dedup` provides a durable, transactional exactly-once
  log that survives process restarts.
* :mod:`batchisolation.retry` bounds retransmission storms.
"""

from .framing import (
    BATCH_MAGIC,
    FRAME_MAGIC,
    FRAME_HEADER_SIZE,
    KIND_BLOCK,
    KIND_MANIFEST,
    Frame,
    FrameStatus,
    parse_batch,
)
from .batch import (
    BatchReadResult,
    BatchWriter,
    decode_batch,
    merge_repair,
)
from .dedup import DedupeLog, DeliverySink, SqlitePayloadSink
from .retry import CircuitOpenError, RetryDecision, RetryPolicy, RetryQueue
from .processor import BatchProcessor, ProcessOutcome

__all__ = [
    "BATCH_MAGIC",
    "FRAME_MAGIC",
    "FRAME_HEADER_SIZE",
    "KIND_BLOCK",
    "KIND_MANIFEST",
    "Frame",
    "FrameStatus",
    "parse_batch",
    "BatchWriter",
    "BatchReadResult",
    "decode_batch",
    "merge_repair",
    "DedupeLog",
    "DeliverySink",
    "SqlitePayloadSink",
    "RetryPolicy",
    "RetryQueue",
    "RetryDecision",
    "CircuitOpenError",
    "BatchProcessor",
    "ProcessOutcome",
]
