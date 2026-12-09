"""Shared helpers for the failure-visibility acceptance campaigns."""

from __future__ import annotations

import time

from failvis import CommitFailed, PersistentStore, WriteRejected
from failvis.tempdir import make_temp_dir


def fresh_dir(prefix: str = "fv-acc-") -> str:
    return make_temp_dir(prefix)


def payload(write_id: str, size: int = 64) -> bytes:
    base = write_id.encode("utf-8")
    if len(base) >= size:
        return base[:size]
    return base + b"." * (size - len(base))


def open_store(directory: str) -> PersistentStore:
    return PersistentStore(directory).open()


def expect_commit_failed(store: PersistentStore, write_id: str) -> tuple[Exception, float]:
    started = time.monotonic()
    try:
        store.commit(write_id, payload(write_id))
    except CommitFailed as exc:
        return exc, (time.monotonic() - started) * 1000.0
    raise AssertionError(f"write {write_id} was falsely acknowledged")


def expect_rejected(store: PersistentStore, write_id: str) -> WriteRejected:
    try:
        store.commit(write_id, payload(write_id))
    except WriteRejected as exc:
        return exc
    raise AssertionError(f"degraded write {write_id} was not rejected")


def wait_recovered(store: PersistentStore, timeout: float = 5.0) -> float:
    if not store.wait_recovered(timeout):
        raise AssertionError("recovery did not finish within 5s")
    events = store.fault_events()
    latest = max(events, key=lambda event: event.sequence)
    return latest.recovery_ms or 0.0


def restart(directory: str) -> PersistentStore:
    store = PersistentStore(directory)
    return store.open()


def verify_restart(directory: str, expected: dict[str, bytes]) -> tuple[list, list]:
    store = restart(directory)
    try:
        visible = set(store.confirmed_records())
        mismatches = []
        for write_id, data in expected.items():
            if not store.contains(write_id):
                mismatches.append(("missing", write_id))
            elif store.read(write_id) != data:
                mismatches.append(("data", write_id))
        extras = sorted(visible - set(expected))
        return mismatches, extras
    finally:
        store.close()


def journal_size(directory: str) -> int:
    path = os.path.join(directory, "journal.wal")
    return os.path.getsize(path) if os.path.exists(path) else 0
