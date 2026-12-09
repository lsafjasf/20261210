"""In-memory key/value store recovered from the WAL committed prefix."""

from __future__ import annotations

import hashlib
from typing import Dict, Optional

from .wal import (
    CommitBoundaryMode,
    OP_DELETE,
    OP_PUT,
    RecoveryScanner,
    RecoveryResult,
    WalWriter,
)


def state_digest(data: Dict[bytes, bytes]) -> str:
    """Deterministic SHA-256 over a key/value mapping."""
    digest = hashlib.sha256()
    for key in sorted(data):
        digest.update(key)
        digest.update(b"\x00")
        digest.update(data[key])
        digest.update(b"\xff")
    return digest.hexdigest()


class KVStore:
    def __init__(
        self,
        wal_path: str,
        mode: CommitBoundaryMode = CommitBoundaryMode.ATOMIC_FRAME,
    ) -> None:
        self.wal_path = wal_path
        self.mode = mode
        self._data: Dict[bytes, bytes] = {}
        self.last_recovery: Optional[RecoveryResult] = None
        self.wrong_commits = 0
        self._writer: Optional[WalWriter] = None
        self._next_txid = 0

    def recover(self, truncate: bool = True) -> RecoveryResult:
        scanner = RecoveryScanner(self.wal_path, mode=self.mode)
        data: Dict[bytes, bytes] = {}
        max_txid = -1
        wrong_commits = 0
        index = 0
        for txn in scanner:
            if txn.txid != index:
                # Recovered a transaction outside the expected commit
                # sequence: an erroneous commit.
                wrong_commits += 1
            index += 1
            max_txid = max(max_txid, txn.txid)
            for op_type, key, value in txn.ops:
                if op_type == OP_PUT:
                    data[key] = value
                elif op_type == OP_DELETE:
                    data.pop(key, None)
        if truncate:
            scanner.truncate()
        result = RecoveryResult(
            transactions=[],
            valid_end=scanner.valid_end,
            stop_reason=scanner.stop_reason,
            repaired_bytes=scanner.repaired_bytes,
            count=scanner.count,
        )
        self.wrong_commits = wrong_commits
        self._data = data
        self._next_txid = max_txid + 1
        self.last_recovery = result
        return result

    def open_writer(self, fsync_every: int = 512) -> None:
        self._writer = WalWriter(self.wal_path, mode=self.mode, fsync_every=fsync_every)

    def commit(self, ops: list) -> int:
        """Commit one transaction on the normal (write) path."""
        if self._writer is None:
            self.open_writer()
        assert self._writer is not None
        txid = self._next_txid
        self._next_txid += 1
        if self.mode is CommitBoundaryMode.ATOMIC_FRAME:
            self._writer.commit(txid, ops)
        else:
            self._writer.begin(txid)
            for op_type, key, value in ops:
                self._writer.append_op(op_type, key, value)
            self._writer.commit(txid)
        for op_type, key, value in ops:
            if op_type == OP_PUT:
                self._data[key] = value
            elif op_type == OP_DELETE:
                self._data.pop(key, None)
        return txid

    def get(self, key: bytes) -> Optional[bytes]:
        return self._data.get(key)

    def __len__(self) -> int:
        return len(self._data)

    def close(self) -> None:
        if self._writer is not None:
            self._writer.close()
            self._writer = None

    def state_digest(self) -> str:
        """Deterministic SHA-256 over the recovered state."""
        return state_digest(self._data)
