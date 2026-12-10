"""Streaming multi-level archiver with task level quota enforcement."""

import hashlib
import json
import os
import shutil
import tempfile
import time

from .container import (
    MAGIC,
    MARKER_DATA,
    MARKER_END,
    MARKER_ENTRY,
    MARKER_FOOTER,
    MARKER_LEVEL,
    MARKER_MANIFEST,
    FrameWriter,
    FastFrameWriter,
    assert_safe_arcname,
    archive_sha256_from_manifest,
    read_archive,
    source_manifest_sha256,
)

DATA_MARKER = MARKER_DATA.encode("ascii")
from .errors import CorruptArchiveError, QuotaExceededError
from .monitor import ResourceMonitor, directory_bytes, read_rss_bytes
from .policy import QuotaConfig


def _collect_single_source(source):
    if os.path.isfile(source):
        return [(os.path.basename(os.path.normpath(source)), os.path.abspath(source),
                 os.path.getsize(source))]
    base = os.path.abspath(source)
    entries = []
    for root, dirs, files in os.walk(base):
        dirs.sort()
        for name in sorted(files):
            full = os.path.join(root, name)
            rel = os.path.relpath(full, base)
            entries.append((rel.replace(os.sep, "/"), full, os.path.getsize(full)))
    entries.sort(key=lambda item: item[0])
    return entries


def collect_source_files(source):
    """Return sorted ``(arcname, absolute_path, size)`` tuples for a source.

    A source may be a file, a directory, or a list of either.  Multiple
    sources are namespaced by their basename so their entries cannot collide.
    """
    if isinstance(source, (list, tuple)):
        sources = list(source)
        entries = []
        for item in sources:
            prefix = os.path.basename(os.path.normpath(os.fspath(item)))
            for arcname, path, size in _collect_single_source(os.fspath(item)):
                if os.path.isdir(os.fspath(item)):
                    arcname = f"{prefix}/{arcname}" if arcname else prefix
                entries.append((arcname, path, size))
        entries.sort(key=lambda item: item[0])
        return entries
    return _collect_single_source(os.fspath(source))


class ArchiveTask:
    """Description of one archive execution."""

    def __init__(self, task_id, source, output_path, depth, config=None,
                 temp_root=None, rate_limit_bytes_per_second=None):
        self.task_id = task_id
        self.source = source
        self.output_path = os.path.abspath(output_path)
        self.depth = int(depth)
        if self.depth < 1:
            raise ValueError("depth must be at least 1")
        self.config = config or QuotaConfig()
        self.temp_root = temp_root
        if rate_limit_bytes_per_second is not None:
            self.config.rate_limit_bytes_per_second = rate_limit_bytes_per_second


def _build_manifest(task, source_bytes, file_count, temp_limit):
    manifest = {
        "format": "MLA",
        "version": 1,
        "task_id": task.task_id,
        "config": task.config.to_dict(),
        "source_bytes": source_bytes,
        "metadata": {
            "levels": task.depth,
            "source_file_count": file_count,
            "temp_limit_bytes": temp_limit,
        },
    }
    return manifest


def _throttle(config, bytes_written, window_start, window_bytes):
    """Token bucket style pacing; returns ``(window_start, window_bytes, waited)``."""
    rate = config.rate_limit_bytes_per_second
    if not rate:
        return window_start, window_bytes, 0.0
    now = time.monotonic()
    window_bytes += bytes_written
    elapsed = now - window_start
    allowed = rate * elapsed
    waited = 0.0
    if window_bytes > allowed:
        waited = (window_bytes - allowed) / rate
        time.sleep(waited)
        window_start = time.monotonic()
        window_bytes = 0
    elif elapsed >= 0.1:
        window_start = now
        window_bytes = 0
    return window_start, window_bytes, waited


def _write_source_tree(writer, task, monitor, staging_dir, manifest_entries):
    config = task.config
    files = collect_source_files(task.source)
    chunks = 0
    throttle_waited = 0.0
    window_start = time.monotonic()
    window_bytes = 0
    rate_limited = bool(config.rate_limit_bytes_per_second)
    synchronous_sampling = not monitor.background_polling
    yield_every = config.schedule_yield_every_chunks
    for arcname, full_path, _size in files:
        assert_safe_arcname(arcname)
        entry_header = {"name": arcname, "mode": 420}
        writer.write_frame(MARKER_ENTRY, entry_header, monitor=monitor)
        digest = hashlib.sha256()
        size = 0
        # Staging mode materializes each entry in the temp root so the
        # temporary-space quota has real bytes to measure.
        staging_handle = None
        staging_path = None
        if staging_dir is not None:
            staging_path = os.path.join(staging_dir, arcname.replace("/", "_"))
            os.makedirs(os.path.dirname(staging_path) or staging_dir, exist_ok=True)
            staging_handle = open(staging_path, "wb")
        with open(full_path, "rb") as source_stream:
            staged_bytes = 0
            while True:
                block = source_stream.read(config.chunk_size)
                if not block:
                    break
                digest.update(block)
                size += len(block)
                if staging_handle is not None:
                    staged_bytes += len(block)
                    if staged_bytes > monitor.temp_limit:
                        staging_handle.close()
                        raise QuotaExceededError(
                            "temp_bytes",
                            monitor.temp_limit,
                            staged_bytes,
                            f"temporary usage {staged_bytes} bytes exceeds "
                            f"20% source limit {monitor.temp_limit} bytes",
                        )
                    staging_handle.write(block)
                # Account the frame before writing it so a data block cannot
                # overshoot the cumulative output ceiling even briefly.
                monitor.account_output(len(block) + 5)
                writer.write_data_frame(DATA_MARKER, block)
                chunks += 1
                if synchronous_sampling:
                    monitor.note_bytes(len(block))
                else:
                    monitor.raise_if_failed()
                if rate_limited:
                    window_start, window_bytes, waited = _throttle(
                        config, len(block), window_start, window_bytes
                    )
                    throttle_waited += waited
                if yield_every and chunks % yield_every == 0:
                    time.sleep(0)
        if staging_handle is not None:
            staging_handle.close()
            monitor.check_temp_now()
            os.remove(staging_path)
        footer = {"name": arcname, "mode": 420, "size": size,
                  "sha256": digest.hexdigest()}
        writer.write_frame(MARKER_FOOTER, footer, monitor=monitor)
        manifest_entries.append((arcname, size, digest.hexdigest()))
    return files, chunks, throttle_waited


def _failure_result(task, monitor, error, started, cleanup_completed, temp_dir):
    if monitor is not None:
        monitor.raise_if_failed = lambda: None
    try:
        if os.path.exists(task.output_path):
            os.remove(task.output_path)
    except OSError:
        pass
    if temp_dir is not None:
        shutil.rmtree(temp_dir, ignore_errors=True)
    return {
        "task_id": task.task_id,
        "status": "terminated",
        "succeeded": False,
        "output_path": task.output_path,
        "archive_depth": task.depth,
        "resources": _resource_snapshot(task, monitor, started, 0, 0.0, temp_dir),
        "error": error.to_dict() if hasattr(error, "to_dict") else {"type": type(error).__name__,
                                                                     "reason": str(error)},
        "checksums": None,
        "cleanup_completed": cleanup_completed,
    }


def _resource_snapshot(task, monitor, started, chunks, throttle_waited, temp_dir):
    temp_bytes = directory_bytes(temp_dir) if temp_dir else 0
    return {
        "source_bytes": monitor.source_bytes if monitor else 0,
        "output_bytes": monitor.output_bytes if monitor else 0,
        "temp_bytes": temp_bytes,
        "depth_reached": task.depth,
        "memory_peak_bytes": monitor.memory_peak_bytes if monitor else read_rss_bytes(),
        "elapsed_seconds": round(time.monotonic() - started, 6),
        "chunks": chunks,
        "throttle_wait_seconds": round(throttle_waited, 6),
    }


def run_archive_task(task, use_staging_temp=False, cancel_event=None):
    """Execute an archive task, enforcing every configured quota."""
    task.config.validate()
    started = time.monotonic()

    files = collect_source_files(task.source)
    source_bytes = sum(size for _n, _p, size in files)
    temp_limit = task.config.temp_limit_for_source(source_bytes)

    try:
        task.config.check_depth(task.depth)
    except QuotaExceededError as error:
        return _failure_result(task, None, error, started, True, None)

    temp_dir = None
    if task.temp_root is not None:
        os.makedirs(task.temp_root, exist_ok=True)
        temp_dir = tempfile.mkdtemp(prefix=f"mla-{task.task_id}-", dir=task.temp_root)
    staging_dir = temp_dir if use_staging_temp else None

    monitor = ResourceMonitor(task.config, source_bytes, temp_root=temp_dir).start()
    output_dir = os.path.dirname(task.output_path)
    if output_dir:
        os.makedirs(output_dir, exist_ok=True)
    # Keep the output buffer in the sweet spot measured on this workload:
    # undersized buffers trigger extra syscalls, while megabyte buffers stall
    # the kernel write path. Both extremes measurably halve throughput.
    stream = open(task.output_path, "wb",
                  buffering=min(256 * 1024, max(64 * 1024, task.config.chunk_size)))
    writer = FastFrameWriter(stream, record_sha256=True)
    manifest_entries = []
    chunks = 0
    throttle_waited = 0.0
    level_frames = []
    try:
        monitor.account_output(len(MAGIC))
        stream.write(MAGIC)
        writer.bytes_written += len(MAGIC)
        manifest = _build_manifest(task, source_bytes, len(files), temp_limit)
        manifest_bytes = json.dumps(
            manifest, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        writer.write_frame(MARKER_MANIFEST, manifest, monitor=monitor)

        for depth in range(1, task.depth + 1):
            task.config.check_depth(depth)
            if cancel_event is not None and cancel_event.is_set():
                raise QuotaExceededError("cancelled", 0, 1, "task cancelled by caller")
            level_frame = {"depth": depth, "label": f"archive-level-{depth:02d}",
                           "phase": "begin"}
            level_frames.append(level_frame)
            writer.write_frame(MARKER_LEVEL, level_frame, monitor=monitor)

        tree_files, chunks, throttle_waited = _write_source_tree(
            writer, task, monitor, staging_dir, manifest_entries
        )

        for depth in range(task.depth, 0, -1):
            level_frame = {"depth": depth, "phase": "end"}
            level_frames.append(level_frame)
            writer.write_frame(MARKER_LEVEL, level_frame, monitor=monitor)

        manifest_sha = source_manifest_sha256(manifest_entries)
        terminator = {"entry_count": len(manifest_entries), "manifest_sha256": manifest_sha}
        writer.write_frame(MARKER_END, terminator, monitor=monitor)
        writer.flush()
        stream.close()
        failure = monitor.stop()
        if failure is not None:
            raise failure
        archive_sha = archive_sha256_from_manifest(manifest_bytes, terminator, level_frames)
        result = {
            "task_id": task.task_id,
            "status": "succeeded",
            "succeeded": True,
            "output_path": task.output_path,
            "archive_depth": task.depth,
            "resources": _resource_snapshot(
                task, monitor, started, chunks, throttle_waited, temp_dir),
            "error": None,
            "checksums": {"archive_sha256": archive_sha, "manifest_sha256": manifest_sha},
            "cleanup_completed": True,
        }
    except (QuotaExceededError,) as error:
        stream.close()
        monitor.stop()
        return _failure_result(task, monitor, error, started, True, temp_dir)
    finally:
        if temp_dir is not None and os.path.isdir(temp_dir):
            shutil.rmtree(temp_dir, ignore_errors=True)
    return result


def _file_sha256(path):
    digest = hashlib.sha256()
    with open(path, "rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def verify_archive(path, expected_depth=None):
    """Validate framing, level nesting, checksums and the terminator."""
    manifest, frames = read_archive(path)
    if expected_depth is not None and manifest["metadata"]["levels"] != expected_depth:
        raise CorruptArchiveError("manifest depth mismatch")
    open_levels = []
    entries = {}
    data_buffers = {}
    terminator = None
    for marker, body in frames:
        if marker == MARKER_LEVEL:
            if body["phase"] == "begin":
                open_levels.append(body["depth"])
            else:
                if not open_levels or open_levels.pop() != body["depth"]:
                    raise CorruptArchiveError("unbalanced level frames")
        elif marker == MARKER_ENTRY:
            name = body["name"]
            assert_safe_arcname(name)
            entries[name] = {"size": 0, "digest": hashlib.sha256()}
            data_buffers[name] = name
        elif marker == MARKER_DATA:
            if not data_buffers:
                raise CorruptArchiveError("data frame without an entry")
            name = next(reversed(data_buffers))
            entries[name]["digest"].update(body)
            entries[name]["size"] += len(body)
        elif marker == MARKER_FOOTER:
            name = body["name"]
            record = entries.get(name)
            if record is None:
                raise CorruptArchiveError(f"footer for unknown entry {name}")
            if record["size"] != body["size"]:
                raise CorruptArchiveError(f"size mismatch for {name}")
            if record["digest"].hexdigest() != body["sha256"]:
                raise CorruptArchiveError(f"checksum mismatch for {name}")
            data_buffers.pop(name, None)
        elif marker == MARKER_END:
            terminator = body
    if open_levels:
        raise CorruptArchiveError("unterminated level frames")
    if terminator is None:
        raise CorruptArchiveError("missing terminator frame")
    if terminator["entry_count"] != len(entries):
        raise CorruptArchiveError("terminator entry count mismatch")
    rebuilt = source_manifest_sha256(
        (name, record["size"], record["digest"].hexdigest())
        for name, record in entries.items()
    )
    if rebuilt != terminator["manifest_sha256"]:
        raise CorruptArchiveError("manifest checksum mismatch")
    return {"ok": True, "entries": len(entries),
            "manifest": manifest, "terminator": terminator}


def extract_archive(path, destination):
    """Restore every entry below ``destination`` and return extracted names."""
    _manifest, frames = read_archive(path)
    os.makedirs(destination, exist_ok=True)
    output = None
    written = []
    for marker, body in frames:
        if marker == MARKER_ENTRY:
            name = body["name"]
            assert_safe_arcname(name)
            target = os.path.join(destination, name)
            os.makedirs(os.path.dirname(target) or destination, exist_ok=True)
            output = open(target, "wb")
            written.append(name)
        elif marker == MARKER_DATA:
            if output is None:
                raise CorruptArchiveError("data frame without an entry")
            output.write(body)
        elif marker == MARKER_FOOTER:
            if output is not None:
                output.close()
                output = None
    if output is not None:
        output.close()
    return written
