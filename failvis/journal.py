"""Durable write-ahead journal.

Each committed write is encoded as a length-prefixed, CRC32-checksummed frame
and made durable with ``flush`` + ``fsync`` before the store acknowledges the
write. If the flush path fails (real I/O error or an injected fault) the frame
is only ever written as a torn tail that is never acknowledged; on the next
open the torn tail is detected via the checksum/length and truncated.
"""

from __future__ import annotations

import base64
import json
import os
import struct
import zlib

from .errors import FlushError

MAGIC = b"FVB1"
HEADER = struct.Struct(">4sIBI")  # magic, length, flags, crc32
FLAG_COMMIT = 1


class DurableJournal:
    """Append-only durable journal with replay and torn-tail repair."""

    def __init__(self, path: str, controller=None):
        self.path = path
        self.controller = controller
        self._fh = None
        self._committed: dict[str, dict] = {}
        self._dedup: dict[str, str] = {}
        self._write_seq = 0
        self.repaired_tails = 0

    # ------------------------------------------------------------------ open
    def open(self) -> "DurableJournal":
        directory = os.path.dirname(self.path)
        if directory:
            os.makedirs(directory, exist_ok=True)
        if os.path.exists(self.path):
            self._replay()
        self._fh = open(self.path, "ab", buffering=0)
        return self

    def _replay(self) -> dict:
        valid_offset = 0
        with open(self.path, "rb") as handle:
            while True:
                header = handle.read(HEADER.size)
                if not header:
                    break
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
                self._apply_record(record)
                valid_offset = handle.tell()
        size = os.path.getsize(self.path)
        if size != valid_offset:
            with open(self.path, "r+b") as handle:
                handle.truncate(valid_offset)
                handle.flush()
                os.fsync(handle.fileno())
            self.repaired_tails += 1
        return {"committed": len(self._committed), "truncated_bytes": size - valid_offset}

    def _apply_record(self, record: dict) -> None:
        write_id = record["write_id"]
        self._write_seq = max(self._write_seq, record.get("seq", 0))
        self._committed[write_id] = record
        dedup_key = record.get("dedup_key")
        if dedup_key is not None:
            self._dedup[dedup_key] = write_id

    # --------------------------------------------------------------- commits
    def append_commit(self, write_id: str, data: bytes, *, dedup_key: str | None = None) -> dict:
        """Durably append a commit; raise :class:`FlushError` on flush failure.

        On failure no success is returned and the record is not applied to the
        in-memory index. A torn frame may remain on disk but is removed by the
        next replay/repair, so the failed write is never visible.
        """
        self._write_seq += 1
        record = {
            "write_id": write_id,
            "seq": self._write_seq,
            "dedup_key": dedup_key,
            "data": base64.b64encode(bytes(data)).decode("ascii"),
        }
        payload = json.dumps(record, separators=(",", ":")).encode("utf-8")
        frame = HEADER.pack(MAGIC, len(payload), FLAG_COMMIT, zlib.crc32(payload) & 0xFFFFFFFF)
        frame += payload

        spec = None
        if self.controller is not None:
            spec = self.controller.check_write(write_id)
        try:
            if spec is not None:
                self._write_torn(frame)
            else:
                self._fh.write(frame)
                self._fh.flush()
                os.fsync(self._fh.fileno())
        except OSError as exc:
            spec = spec or _os_spec(exc)
            event = self._report_failure(write_id, spec)
            raise FlushError(write_id, event.event_id, spec["reason"], cause=exc) from exc
        if spec is not None:
            event = self._report_failure(write_id, spec)
            raise FlushError(write_id, event.event_id, spec["reason"])

        self._apply_record(record)
        return record

    def _write_torn(self, frame: bytes) -> None:
        # Simulate a flush that reaches the page cache partially but never
        # becomes durable: no fsync, and a truncated payload is left behind.
        cut = max(HEADER.size, len(frame) // 2)
        self._fh.write(frame[:cut])
        self._fh.flush()

    def _report_failure(self, write_id: str, spec: dict):
        if self.controller is None:
            raise RuntimeError("flush failure without a fault controller")
        return self.controller.on_flush_failure(write_id, spec["reason"])

    # ---------------------------------------------------------------- repair
    def repair_tail(self) -> bool:
        """Truncate any torn tail left by a failed flush.

        Returns ``True`` when the journal is clean afterwards.
        """
        self._fh.flush()
        valid_offset = self._scan_valid_offset()
        size = os.path.getsize(self.path)
        if size != valid_offset:
            self._fh.close()
            with open(self.path, "r+b") as handle:
                handle.truncate(valid_offset)
                handle.flush()
                os.fsync(handle.fileno())
            self._fh = open(self.path, "ab", buffering=0)
            self.repaired_tails += 1
            return True
        self._fh.flush()
        os.fsync(self._fh.fileno())
        return True

    def _scan_valid_offset(self) -> int:
        valid_offset = 0
        with open(self.path, "rb") as handle:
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
                valid_offset = handle.tell()
        return valid_offset

    # ----------------------------------------------------------------- reads
    def get(self, write_id: str) -> dict | None:
        return self._committed.get(write_id)
    def contains(self, write_id: str) -> bool:
        return write_id in self._committed

    def dedup_lookup(self, dedup_key: str) -> str | None:
        return self._dedup.get(dedup_key)

    def all_records(self) -> list[dict]:
        return sorted(self._committed.values(), key=lambda item: item["seq"])

    def close(self) -> None:
        if self._fh is not None:
            self._fh.close()
            self._fh = None


def _os_spec(exc: OSError) -> dict:
    return {"reason": f"os error: {exc.strerror or exc}"}
