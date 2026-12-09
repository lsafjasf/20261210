"""Storage backends for the batch WAL.

``OsStorage`` is the production backend.  It uses unbuffered ``os`` calls and
fsyncs both files and their parent directory at the required boundaries.
``FaultyStorage`` is a deterministic crash laboratory backend; it separates
volatile writes from fsynced durable state and can roll the latter back to the
last durability barrier.
"""

from __future__ import annotations

import fcntl
import os
import random
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Protocol

from .errors import SimulatedPowerLoss


class WritableFile(Protocol):
    @property
    def size(self) -> int: ...

    def write_all(self, data: bytes) -> None: ...

    def fsync(self) -> None: ...

    def truncate(self, size: int) -> None: ...

    def close(self) -> None: ...


class ReadableFile(Protocol):
    def read(self, size: int = -1) -> bytes: ...

    def close(self) -> None: ...


class Storage(Protocol):
    def ensure_directory(self) -> None: ...

    def list_names(self) -> list[str]: ...

    def exists(self, name: str) -> bool: ...

    def open_append(self, name: str) -> WritableFile: ...

    def open_read(self, name: str) -> ReadableFile: ...

    def truncate(self, name: str, size: int) -> None: ...

    def unlink(self, name: str) -> None: ...

    def fsync_directory(self) -> None: ...


def _safe_name(name: str) -> str:
    candidate = Path(name)
    if not name or candidate.name != name or name in {".", ".."} or "/" in name:
        raise ValueError(f"invalid storage file name: {name!r}")
    return name


class OsWritableFile:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
        self._size = os.fstat(self.fd).st_size
        self._closed = False

    @property
    def size(self) -> int:
        return self._size

    def write_all(self, data: bytes) -> None:
        view = memoryview(data)
        written = 0
        while written < len(data):
            count = os.write(self.fd, view[written:])
            if count <= 0:
                raise OSError("short write to WAL segment")
            written += count
            self._size += count

    def fsync(self) -> None:
        os.fsync(self.fd)

    def truncate(self, size: int) -> None:
        os.ftruncate(self.fd, size)
        self._size = size

    def close(self) -> None:
        if not self._closed:
            os.close(self.fd)
            self._closed = True


class OsReadableFile:
    def __init__(self, path: Path) -> None:
        self.fd = os.open(path, os.O_RDONLY)
        self._closed = False

    def read(self, size: int = -1) -> bytes:
        if size is None or size < 0:
            chunks: list[bytes] = []
            while True:
                chunk = os.read(self.fd, 1024 * 1024)
                if not chunk:
                    break
                chunks.append(chunk)
            return b"".join(chunks)
        return os.read(self.fd, size)

    def close(self) -> None:
        if not self._closed:
            os.close(self.fd)
            self._closed = True


class OsStorage:
    def __init__(self, root: str | os.PathLike[str]) -> None:
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self._lock_fd: int | None = None

    def ensure_directory(self) -> None:
        self.root.mkdir(parents=True, exist_ok=True)

    def list_names(self) -> list[str]:
        return sorted(path.name for path in self.root.iterdir() if path.is_file())

    def exists(self, name: str) -> bool:
        return (self.root / _safe_name(name)).exists()

    def open_append(self, name: str) -> OsWritableFile:
        return OsWritableFile(self.root / _safe_name(name))

    def open_read(self, name: str) -> OsReadableFile:
        return OsReadableFile(self.root / _safe_name(name))

    def truncate(self, name: str, size: int) -> None:
        path = self.root / _safe_name(name)
        fd = os.open(path, os.O_RDWR)
        try:
            os.ftruncate(fd, size)
            os.fsync(fd)
        finally:
            os.close(fd)

    def unlink(self, name: str) -> None:
        path = self.root / _safe_name(name)
        try:
            path.unlink()
        except FileNotFoundError:
            pass

    def fsync_directory(self) -> None:
        flags = os.O_RDONLY
        if hasattr(os, "O_DIRECTORY"):
            flags |= os.O_DIRECTORY
        fd = os.open(self.root, flags)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def acquire_process_lock(self) -> int:
        if self._lock_fd is not None:
            return self._lock_fd
        path = self.root / "wal.lock"
        self._lock_fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o644)
        fcntl.flock(self._lock_fd, fcntl.LOCK_EX)
        return self._lock_fd

    def release_process_lock(self) -> None:
        if self._lock_fd is not None:
            try:
                fcntl.flock(self._lock_fd, fcntl.LOCK_UN)
            finally:
                os.close(self._lock_fd)
                self._lock_fd = None


@dataclass
class FaultConfig:
    seed: int = 0
    write_delay_seconds: float = 0.0
    fsync_delay_seconds: float = 0.0
    directory_fsync_delay_seconds: float = 0.0
    partial_write_probability: float = 0.0
    before_fsync_crash_probability: float = 0.0
    after_fsync_crash_probability: float = 0.0
    after_directory_fsync_crash_probability: float = 0.0


@dataclass
class FaultEvent:
    kind: str
    name: str
    detail: str = ""


class FaultyDisk:
    """In-memory disk with a volatile cache and a fsynced durability image."""

    def __init__(self, config: FaultConfig | None = None) -> None:
        self.config = config or FaultConfig()
        self.rng = random.Random(self.config.seed)
        self.lock = threading.RLock()
        self.volatile_files: dict[str, bytearray] = {}
        self.durable_files: dict[str, bytes] = {}
        self.volatile_entries: set[str] = set()
        self.durable_entries: set[str] = set()
        self.power_failed = False
        self.events: list[FaultEvent] = []

    def attach(self) -> None:
        with self.lock:
            self.power_failed = False

    def power_loss(self) -> None:
        with self.lock:
            self._power_loss_locked()

    def _power_loss_locked(self) -> None:
        self.volatile_files = {
            name: bytearray(data) for name, data in self.durable_files.items()
        }
        self.volatile_entries = set(self.durable_entries)
        self.power_failed = True
        self.events.append(FaultEvent("power_loss", "<disk>"))

    def _check_alive(self) -> None:
        if self.power_failed:
            raise SimulatedPowerLoss("storage is unavailable after simulated power loss")

    def create(self, name: str) -> None:
        with self.lock:
            self._check_alive()
            self.volatile_files.setdefault(name, bytearray())
            self.volatile_entries.add(name)

    def append(self, name: str, data: bytes) -> int:
        with self.lock:
            self._check_alive()
            if self.config.write_delay_seconds:
                time.sleep(self.config.write_delay_seconds)
            buffer = self.volatile_files.setdefault(name, bytearray())
            if self.rng.random() < self.config.partial_write_probability and len(data) > 1:
                cut = self.rng.randrange(1, len(data))
                buffer.extend(data[:cut])
                self.events.append(
                    FaultEvent("partial_write", name, f"{cut}/{len(data)}")
                )
                self._power_loss_locked()
                raise SimulatedPowerLoss(f"partial write of {cut}/{len(data)} bytes")
            buffer.extend(data)
            return len(data)

    def fsync_file(self, name: str) -> None:
        with self.lock:
            self._check_alive()
            if self.config.fsync_delay_seconds:
                time.sleep(self.config.fsync_delay_seconds)
            if self.rng.random() < self.config.before_fsync_crash_probability:
                self.events.append(FaultEvent("crash_before_fsync", name))
                self._power_loss_locked()
                raise SimulatedPowerLoss("power loss before file fsync completed")
            self.durable_files[name] = bytes(self.volatile_files.get(name, bytearray()))
            if self.rng.random() < self.config.after_fsync_crash_probability:
                self.events.append(FaultEvent("crash_after_fsync", name))
                self._power_loss_locked()
                raise SimulatedPowerLoss("power loss immediately after file fsync")

    def fsync_directory(self) -> None:
        with self.lock:
            self._check_alive()
            if self.config.directory_fsync_delay_seconds:
                time.sleep(self.config.directory_fsync_delay_seconds)
            self.durable_entries = set(self.volatile_entries)
            if self.rng.random() < self.config.after_directory_fsync_crash_probability:
                self.events.append(FaultEvent("crash_after_dir_fsync", "<dir>"))
                self._power_loss_locked()
                raise SimulatedPowerLoss("power loss after directory fsync")

    def truncate(self, name: str, size: int) -> None:
        with self.lock:
            self._check_alive()
            buffer = self.volatile_files.setdefault(name, bytearray())
            if size < 0 or size > len(buffer):
                raise ValueError("invalid truncate size")
            del buffer[size:]
            self.durable_files[name] = bytes(buffer)

    def unlink(self, name: str) -> None:
        with self.lock:
            self.volatile_files.pop(name, None)
            self.durable_files.pop(name, None)
            self.volatile_entries.discard(name)
            self.durable_entries.discard(name)


class FaultyWritableFile:
    def __init__(self, disk: FaultyDisk, name: str) -> None:
        self.disk = disk
        self.name = name
        self._closed = False

    @property
    def size(self) -> int:
        with self.disk.lock:
            return len(self.disk.volatile_files.get(self.name, bytearray()))

    def write_all(self, data: bytes) -> None:
        self.disk.append(self.name, data)

    def fsync(self) -> None:
        self.disk.fsync_file(self.name)

    def truncate(self, size: int) -> None:
        self.disk.truncate(self.name, size)

    def close(self) -> None:
        self._closed = True


class FaultyReadableFile:
    def __init__(self, disk: FaultyDisk, name: str) -> None:
        self.disk = disk
        self.name = name
        self.position = 0

    def read(self, size: int = -1) -> bytes:
        with self.disk.lock:
            data = bytes(self.disk.volatile_files.get(self.name, b""))
        if size is None or size < 0:
            chunk = data[self.position :]
            self.position = len(data)
        else:
            chunk = data[self.position : self.position + size]
            self.position += len(chunk)
        return chunk

    def close(self) -> None:
        return None


class FaultyStorage:
    """Storage adapter around :class:`FaultyDisk`."""

    def __init__(self, disk: FaultyDisk | None = None, config: FaultConfig | None = None) -> None:
        self.disk = disk or FaultyDisk(config)
        self.disk.attach()

    def ensure_directory(self) -> None:
        self.disk.attach()

    def list_names(self) -> list[str]:
        with self.disk.lock:
            return sorted(self.disk.volatile_entries)

    def exists(self, name: str) -> bool:
        with self.disk.lock:
            return name in self.disk.volatile_entries

    def open_append(self, name: str) -> FaultyWritableFile:
        self.disk.create(name)
        return FaultyWritableFile(self.disk, name)

    def open_read(self, name: str) -> FaultyReadableFile:
        return FaultyReadableFile(self.disk, name)

    def truncate(self, name: str, size: int) -> None:
        self.disk.truncate(name, size)

    def unlink(self, name: str) -> None:
        self.disk.unlink(name)

    def fsync_directory(self) -> None:
        self.disk.fsync_directory()
