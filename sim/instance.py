"""Simulated database instance with epoch fencing and idempotent commit log."""

from __future__ import annotations

from dataclasses import dataclass, field


class StaleEpochError(RuntimeError):
    """Raised when a write targets an instance that no longer owns the epoch."""


class NotWritableError(RuntimeError):
    """Raised when the instance is read-only or still catching up."""


@dataclass
class DatabaseInstance:
    name: str
    epoch: int
    writable: bool = True
    fenced: bool = False
    write_latency: float = 0.008
    # Idempotency-key -> epoch in which the write first committed.
    commit_log: dict[int, int] = field(default_factory=dict)
    # Highest sequence durably replicated to this instance.
    durable_lsn: int = 0
    accepted_writes: int = 0
    rejected_writes: int = 0

    def write(self, key: int, epoch: int, lsn: int) -> bool:
        """Apply a write. Returns False on duplicate, raises when fenced/stale."""
        if self.fenced or not self.writable:
            self.rejected_writes += 1
            raise NotWritableError(f"{self.name} is not writable")
        if epoch != self.epoch:
            self.rejected_writes += 1
            raise StaleEpochError(
                f"{self.name} epoch={self.epoch} got write epoch={epoch}"
            )
        if key in self.commit_log:
            return False
        self.commit_log[key] = epoch
        self.durable_lsn = max(self.durable_lsn, lsn)
        self.accepted_writes += 1
        return True

    def replicate(self, key: int, lsn: int) -> None:
        """Standby path: persisted replication ACK, same dedup semantics."""
        if key not in self.commit_log:
            self.commit_log[key] = self.epoch
        self.durable_lsn = max(self.durable_lsn, lsn)

    def fence(self) -> None:
        self.fenced = True
        self.writable = False

    def promote(self, new_epoch: int) -> None:
        if new_epoch <= self.epoch:
            raise ValueError("promotion requires a strictly higher epoch")
        self.fenced = False
        self.writable = True
        self.epoch = new_epoch

    def committed_keys(self) -> set[int]:
        return set(self.commit_log)
