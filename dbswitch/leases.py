"""Transaction-lease lifecycle with explicit, confirmed release.

Each in-flight transaction owns a lease bound to one generation's connection.
A lease whose commit outcome is uncertain is parked in ``RELEASE_PENDING`` and
blocks cutover. An old lease can only be migrated to a successor lease after
its release is confirmed (``RELEASED``); ``MIGRATED`` leases are audit
records and can never be reused.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass
from typing import Callable

from .types import LeaseError, LeaseReuseError, LeaseState


@dataclass(slots=True)
class Lease:
    lease_id: str
    request_id: str
    generation: int
    connection_id: str
    state: LeaseState = LeaseState.ISSUED
    migrated_to: str | None = None
    migrated_generation: int | None = None

    @property
    def released(self) -> bool:
        return self.state in (LeaseState.RELEASED, LeaseState.MIGRATED)


class LeaseManager:
    """Issues per-request leases and fences reuse until release is confirmed."""

    def __init__(self, on_change: Callable[[], None] | None = None) -> None:
        self._leases: dict[str, Lease] = {}
        self._next_id = 0
        self._lock = threading.Lock()
        self._on_change = on_change or (lambda: None)
        self.release_pending_total = 0
        self.migrated_total = 0

    def issue(
        self, *, request_id: str, generation: int, connection_id: str
    ) -> Lease:
        with self._lock:
            self._next_id += 1
            lease = Lease(
                lease_id=f"lease-{self._next_id}",
                request_id=request_id,
                generation=generation,
                connection_id=connection_id,
            )
            self._leases[lease.lease_id] = lease
            return lease

    def begin_release(self, lease_id: str, *, confirmed: bool) -> Lease:
        with self._lock:
            lease = self._one(lease_id)
            if lease.state is LeaseState.MIGRATED:
                raise LeaseError("a migrated lease cannot be reused")
            if lease.state is LeaseState.RELEASED:
                if confirmed:
                    return lease
                raise LeaseError("lease is already confirmed released")
            if lease.state is LeaseState.RELEASE_PENDING:
                if not confirmed:
                    return lease
                lease.state = LeaseState.RELEASED
            else:
                lease.state = (
                    LeaseState.RELEASED
                    if confirmed
                    else LeaseState.RELEASE_PENDING
                )
            if not confirmed:
                self.release_pending_total += 1
        self._on_change()
        return lease

    def confirm_release(self, lease_id: str) -> Lease:
        with self._lock:
            lease = self._one(lease_id)
            if lease.state is not LeaseState.RELEASE_PENDING:
                raise LeaseError(
                    f"lease {lease_id} is {lease.state.value}, "
                    "not pending release"
                )
            lease.state = LeaseState.RELEASED
        self._on_change()
        return lease

    def migrate(
        self,
        old_lease_id: str,
        *,
        new_generation: int,
        new_connection_id: str,
        new_request_id: str | None = None,
    ) -> Lease:
        """Issue a successor lease only after the old release is confirmed."""
        with self._lock:
            old = self._one(old_lease_id)
            if old.state is not LeaseState.RELEASED:
                raise LeaseReuseError(
                    f"lease {old_lease_id} is {old.state.value}; "
                    "confirmed release is required before migration"
                )
            self._next_id += 1
            successor = Lease(
                lease_id=f"lease-{self._next_id}",
                request_id=new_request_id or old.request_id,
                generation=new_generation,
                connection_id=new_connection_id,
            )
            old.state = LeaseState.MIGRATED
            old.migrated_to = successor.lease_id
            self._leases[successor.lease_id] = successor
            self.migrated_total += 1
        self._on_change()
        return successor

    def migrate_released(
        self, old_generation: int, new_generation: int
    ) -> int:
        """Archive confirmed old leases into the new generation's audit scope."""
        with self._lock:
            migrated = 0
            for lease in self._leases.values():
                if (
                    lease.generation == old_generation
                    and lease.state is LeaseState.RELEASED
                ):
                    lease.state = LeaseState.MIGRATED
                    lease.migrated_generation = new_generation
                    migrated += 1
            self.migrated_total += migrated
        if migrated:
            self._on_change()
        return migrated

    def active_count(self, generation: int | None = None) -> int:
        with self._lock:
            return sum(
                1
                for lease in self._leases.values()
                if lease.state
                in (LeaseState.ISSUED, LeaseState.RELEASE_PENDING)
                and (
                    generation is None
                    or lease.generation == generation
                )
            )

    def pending_count(self) -> int:
        with self._lock:
            return sum(
                1
                for lease in self._leases.values()
                if lease.state is LeaseState.RELEASE_PENDING
            )

    def released_count(self, generation: int | None = None) -> int:
        with self._lock:
            return sum(
                1
                for lease in self._leases.values()
                if lease.released
                and (
                    generation is None
                    or lease.generation == generation
                )
            )

    def get(self, lease_id: str) -> Lease:
        with self._lock:
            return self._one(lease_id)

    def all_leases(self) -> tuple[Lease, ...]:
        with self._lock:
            return tuple(self._leases.values())

    def _one(self, lease_id: str) -> Lease:
        try:
            return self._leases[lease_id]
        except KeyError as exc:
            raise LeaseError(f"unknown lease {lease_id}") from exc
