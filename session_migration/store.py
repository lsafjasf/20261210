from __future__ import annotations

import threading
from typing import Any

from .models import (
    LoginRequest,
    LoginOutcome,
    MigrationPhase,
    Operation,
    SessionRecord,
    Snapshot,
    checksum,
    deterministic_id,
    time_ns,
)


class SessionNotFoundError(KeyError):
    pass


class SessionStore:
    """In-memory session instance with request and login-key idempotency."""

    def __init__(self, instance_id: str) -> None:
        self.instance_id = instance_id
        self._lock = threading.RLock()
        self.sessions: dict[str, SessionRecord] = {}
        self.request_index: dict[str, str] = {}
        self.login_key_index: dict[str, str] = {}
        self.applied_operation_ids: set[str] = set()
        self.operation_log: list[Operation] = []
        self._sequence = 0
        self.snapshot_cursor = -1
        self.phase = MigrationPhase.INITIAL

    def _put_locked(self, record: SessionRecord) -> None:
        self.sessions[record.session_id] = record
        if record.request_id:
            self.request_index[record.request_id] = record.session_id
        if record.login_key:
            self.login_key_index[record.login_key] = record.session_id

    def _append_locked(self, kind: str, record: SessionRecord) -> Operation:
        seq = self._sequence
        self._sequence += 1
        operation = Operation(
            op_id=f"{self.instance_id}:{seq}",
            seq=seq,
            kind=kind,
            source_instance_id=self.instance_id,
            session_id=record.session_id,
            occurred_ns=record.updated_at_ns or time_ns(),
            record=record.to_dict(),
        )
        self.operation_log.append(operation)
        return operation

    def seed(self, record: SessionRecord) -> Operation:
        with self._lock:
            self._put_locked(record)
            return self._append_locked("seed", record)

    def login(self, request: LoginRequest, now_ns: int | None = None) -> LoginOutcome:
        current_ns = time_ns() if now_ns is None else now_ns
        with self._lock:
            existing_by_request = self.request_index.get(request.request_id)
            if existing_by_request is not None:
                return LoginOutcome(
                    session=self.sessions[existing_by_request],
                    replayed=True,
                )

            existing_by_key = self.login_key_index.get(request.login_key)
            if existing_by_key is not None:
                session = self.sessions[existing_by_key]
                self.request_index[request.request_id] = session.session_id
                return LoginOutcome(session=session, key_reused=True)

            session_id = request.session_id or deterministic_id(
                "sess", self.instance_id, request.request_id
            )
            record = SessionRecord(
                session_id=session_id,
                identity_id=request.identity_id,
                request_id=request.request_id,
                login_key=request.login_key,
                generation=request.generation,
                roles=tuple(request.roles),
                created_at_ns=current_ns,
                updated_at_ns=current_ns,
                payload=request.payload,
            )
            self._put_locked(record)
            operation = self._append_locked("login", record)
            return LoginOutcome(session=record, created=True, operation=operation)

    def heartbeat(
        self,
        session_id: str,
        now_ns: int | None = None,
    ) -> tuple[SessionRecord, Operation]:
        current_ns = time_ns() if now_ns is None else now_ns
        with self._lock:
            record = self.sessions.get(session_id)
            if record is None:
                raise SessionNotFoundError(session_id)
            record.heartbeat_count += 1
            record.last_seen_ns = current_ns
            record.updated_at_ns = current_ns
            record.version += 1
            operation = self._append_locked("heartbeat", record)
            return record, operation

    def advance_generation(
        self,
        session_id: str,
        generation: int,
        roles: tuple[str, ...] | None = None,
        now_ns: int | None = None,
    ) -> tuple[SessionRecord, Operation]:
        current_ns = time_ns() if now_ns is None else now_ns
        with self._lock:
            record = self.sessions.get(session_id)
            if record is None:
                raise SessionNotFoundError(session_id)
            record.generation = generation
            if roles is not None:
                record.roles = tuple(roles)
            record.updated_at_ns = current_ns
            record.version += 1
            operation = self._append_locked("permission", record)
            return record, operation

    def read(self, session_id: str) -> SessionRecord:
        with self._lock:
            record = self.sessions.get(session_id)
            if record is None:
                raise SessionNotFoundError(session_id)
            return SessionRecord.from_dict(record.to_dict())

    def has(self, session_id: str) -> bool:
        with self._lock:
            return session_id in self.sessions

    def count(self) -> int:
        with self._lock:
            return len(self.sessions)

    def session_ids(self) -> list[str]:
        with self._lock:
            return sorted(self.sessions)

    def fingerprint_payload(self) -> list[dict[str, Any]]:
        with self._lock:
            return [self.sessions[session_id].fingerprint() for session_id in sorted(self.sessions)]

    def fingerprint(self) -> str:
        return checksum(self.fingerprint_payload())

    def snapshot(self, migration_id: str, now_ns: int | None = None) -> Snapshot:
        with self._lock:
            cursor = self.operation_log[-1].seq if self.operation_log else -1
            return Snapshot(
                migration_id=migration_id,
                source_instance_id=self.instance_id,
                cursor_seq=cursor,
                created_ns=time_ns() if now_ns is None else now_ns,
                sessions=[record.to_dict() for _, record in sorted(self.sessions.items())],
            )

    def load_snapshot(self, snapshot: Snapshot) -> int:
        with self._lock:
            self.sessions.clear()
            self.request_index.clear()
            self.login_key_index.clear()
            for value in snapshot.sessions:
                self._put_locked(SessionRecord.from_dict(value))
            self.snapshot_cursor = snapshot.cursor_seq
            return len(snapshot.sessions)

    def apply_operation(self, operation: Operation) -> bool:
        with self._lock:
            if operation.op_id in self.applied_operation_ids:
                return False
            record = SessionRecord.from_dict(operation.record)
            self._put_locked(record)
            self.applied_operation_ids.add(operation.op_id)
            return True

    def remove_session(self, session_id: str) -> SessionRecord | None:
        with self._lock:
            record = self.sessions.pop(session_id, None)
            if record is None:
                return None
            if record.request_id and self.request_index.get(record.request_id) == session_id:
                del self.request_index[record.request_id]
            if record.login_key and self.login_key_index.get(record.login_key) == session_id:
                del self.login_key_index[record.login_key]
            return record
