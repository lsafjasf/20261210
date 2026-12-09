"""Generation-bound connection pools with confirmed-release retirement.

A connection that is released without a confirmed commit (an ambiguous
transaction outcome) enters ``RELEASE_PENDING`` and is never handed out again
until :meth:`ConnectionPool.confirm_release` proves the release. During a
cutover, idle connections are moved to ``DRAINING`` and retired (closed) at
the handoff point; in-flight connections are closed only after their leases
finish with a confirmed release.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass

from .types import ConnectionState, SwitchError


@dataclass(slots=True)
class Connection:
    connection_id: str
    generation: int
    state: ConnectionState = ConnectionState.READY
    lease_id: str | None = None


@dataclass(slots=True)
class PoolSnapshot:
    generation: int
    ready: int
    in_use: int
    draining: int
    release_pending: int
    closed: int
    total: int

    @property
    def converged(self) -> bool:
        """True when no live old-generation connection remains."""
        return (
            self.ready == 0
            and self.in_use == 0
            and self.draining == 0
            and self.release_pending == 0
        )


class ConnectionPool:
    """A fixed-capacity pool that never reassigns an unconfirmed lease."""

    def __init__(self, *, name: str, generation: int, capacity: int = 8) -> None:
        if capacity < 1:
            raise ValueError("capacity must be positive")
        self.name = name
        self.generation = generation
        self.capacity = capacity
        self._connections: dict[str, Connection] = {}
        self._next_id = 0
        self._lock = threading.Lock()
        self._draining = False
        self._retire_on_release = False

    @property
    def draining(self) -> bool:
        with self._lock:
            return self._draining

    def warm(self, count: int | None = None) -> int:
        target = self.capacity if count is None else count
        if not 0 <= target <= self.capacity:
            raise ValueError("warm count must fit pool capacity")
        with self._lock:
            while len(self._connections) < target:
                self._next_id += 1
                connection_id = f"{self.name}-{self.generation}-{self._next_id}"
                self._connections[connection_id] = Connection(
                    connection_id=connection_id,
                    generation=self.generation,
                )
            return len(self._connections)

    def acquire(self, lease_id: str | None = None) -> Connection:
        with self._lock:
            if self._draining:
                raise SwitchError(f"pool {self.name} is draining")
            for connection in self._connections.values():
                if connection.state is ConnectionState.READY:
                    connection.state = ConnectionState.IN_USE
                    connection.lease_id = lease_id
                    return connection
            raise SwitchError(f"pool {self.name} has no ready connection")

    def bind(self, connection_id: str, lease_id: str) -> None:
        with self._lock:
            connection = self._one(connection_id)
            if connection.state is not ConnectionState.IN_USE:
                raise SwitchError(
                    f"connection {connection_id} is not in use"
                )
            connection.lease_id = lease_id

    def begin_drain(self) -> None:
        """Stop new acquisitions and mark idle connections for retirement."""
        with self._lock:
            self._draining = True
            self._retire_on_release = True
            for connection in self._connections.values():
                if connection.state is ConnectionState.READY:
                    connection.state = ConnectionState.DRAINING

    def resume(self) -> None:
        """Abort a drain (rollback): return draining idle connections to READY."""
        with self._lock:
            if not self._draining:
                return
            self._draining = False
            self._retire_on_release = False
            for connection in self._connections.values():
                if connection.state is ConnectionState.DRAINING:
                    connection.state = ConnectionState.READY

    def release(self, connection_id: str, *, release_confirmed: bool) -> None:
        with self._lock:
            connection = self._one(connection_id)
            if connection.state is ConnectionState.CLOSED:
                raise SwitchError(
                    f"connection {connection_id} is already closed"
                )
            if not release_confirmed:
                connection.state = ConnectionState.RELEASE_PENDING
                return
            self._finish_release_locked(connection)

    def confirm_release(self, connection_id: str) -> None:
        """Confirm a quarantined release and finish its lifecycle."""
        with self._lock:
            connection = self._one(connection_id)
            if connection.state is not ConnectionState.RELEASE_PENDING:
                raise SwitchError(
                    f"connection {connection_id} is "
                    f"{connection.state.value}, not release-pending"
                )
            self._finish_release_locked(connection)

    def retire_idle(self) -> int:
        """Close every idle/draining connection at the cutover point."""
        with self._lock:
            retired = 0
            for connection in self._connections.values():
                if connection.state in (
                    ConnectionState.READY,
                    ConnectionState.DRAINING,
                ):
                    connection.state = ConnectionState.CLOSED
                    connection.lease_id = None
                    retired += 1
            return retired

    def snapshot(self) -> PoolSnapshot:
        with self._lock:
            counts = {state: 0 for state in ConnectionState}
            for connection in self._connections.values():
                counts[connection.state] += 1
            return PoolSnapshot(
                generation=self.generation,
                ready=counts[ConnectionState.READY],
                in_use=counts[ConnectionState.IN_USE],
                draining=counts[ConnectionState.DRAINING],
                release_pending=counts[ConnectionState.RELEASE_PENDING],
                closed=counts[ConnectionState.CLOSED],
                total=len(self._connections),
            )

    def _finish_release_locked(self, connection: Connection) -> None:
        if self._retire_on_release:
            connection.state = ConnectionState.CLOSED
            connection.lease_id = None
        else:
            connection.state = ConnectionState.READY
            connection.lease_id = None

    def _one(self, connection_id: str) -> Connection:
        try:
            return self._connections[connection_id]
        except KeyError as exc:
            raise SwitchError(f"unknown connection {connection_id}") from exc
