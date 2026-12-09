"""Baseline durable store used for the throughput comparison.

The baseline performs the same framing and fsync work as the failure-visibility
store but skips the fault-event bookkeeping, degraded-state gate and recovery
monitor. The ratio between the two stores quantifies the overhead of failure
visibility.
"""

from __future__ import annotations

import base64
import json
import os
import struct
import threading
import zlib

from .errors import StoreClosedError

MAGIC = b"FVB1"
HEADER = struct.Struct(">4sIBI")


class BaselineStore:
    def __init__(self, directory: str):
        self.directory = directory
        self._lock = threading.RLock()
        self._fh = None
        self._committed: dict[str, dict] = {}
        self._seq = 0
        self._closed = True

    def open(self) -> "BaselineStore":
        with self._lock:
            if not self._closed:
                return self
            os.makedirs(self.directory, exist_ok=True)
            path = os.path.join(self.directory, "baseline.wal")
            if os.path.exists(path):
                self._replay(path)
            self._fh = open(path, "ab", buffering=0)
            self._closed = False
            return self

    def _replay(self, path: str) -> None:
        valid_offset = 0
        with open(path, "rb") as handle:
            while True:
                header = handle.read(HEADER.size)
                if len(header) < HEADER.size:
                    break
                magic, length, _flags, expected_crc = HEADER.unpack(header)
                if magic != MAGIC:
                    break
                payload = handle.read(length)
                if len(payload) < length:
                    break
                if zlib.crc32(payload) & 0xFFFFFFFF != expected_crc:
                    break
                record = json.loads(payload.decode("utf-8"))
                self._committed[record["write_id"]] = record
                self._seq = max(self._seq, record.get("seq", 0))
                valid_offset = handle.tell()
        if os.path.getsize(path) != valid_offset:
            with open(path, "r+b") as handle:
                handle.truncate(valid_offset)

    def commit(self, write_id: str, data: bytes, *, dedup_key: str | None = None):
        if self._closed:
            raise StoreClosedError("store is closed")
        with self._lock:
            self._seq += 1
            record = {
                "write_id": write_id,
                "seq": self._seq,
                "dedup_key": dedup_key,
                "data": base64.b64encode(bytes(data)).decode("ascii"),
            }
            payload = json.dumps(record, separators=(",", ":")).encode("utf-8")
            frame = HEADER.pack(
                MAGIC, len(payload), 1, zlib.crc32(payload) & 0xFFFFFFFF
            ) + payload
            self._fh.write(frame)
            self._fh.flush()
            os.fsync(self._fh.fileno())
            self._committed[write_id] = record
            return write_id

    def read(self, write_id: str) -> bytes | None:
        if self._closed:
            raise StoreClosedError("store is closed")
        with self._lock:
            record = self._committed.get(write_id)
            return base64.b64decode(record["data"]) if record else None

    def contains(self, write_id: str) -> bool:
        with self._lock:
            return write_id in self._committed

    def confirmed_records(self) -> list[str]:
        with self._lock:
            return [r["write_id"] for r in sorted(self._committed.values(), key=lambda r: r["seq"])]

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._fh.close()
            self._fh = None

    def __enter__(self) -> "BaselineStore":
        return self.open()

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()
