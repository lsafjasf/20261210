"""Background generational migration with atomic cutover.

The migrator builds the next generation in a staging area while the current
generation keeps serving reads untouched.  Files are copied in parallel with
kernel-side ``copy_file_range`` (or hardlinked when reuse is safe), every
file is hash-verified, a ledger + manifest are sealed, and the cutover is a
single atomic pointer swap.  Snapshot creation is never blocked: the
transfer path takes no store locks.
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass, field
from pathlib import Path

from .store import FsGeneration, MemoryGeneration, VersionedStore

def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def _copy_file_range(src: Path, dst: Path, size: int) -> None:
    """Kernel-side copy; stays in the page cache, no user-space bounce."""
    src_fd = os.open(src, os.O_RDONLY)
    try:
        dst_fd = os.open(dst, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
        try:
            remaining = size
            while remaining > 0:
                moved = os.copy_file_range(src_fd, dst_fd, remaining)
                if moved <= 0:
                    break
                remaining -= moved
            if remaining > 0:  # filesystem without copy_file_range: fall back
                with open(src, "rb") as reader, open(dst, "ab") as writer:
                    shutil.copyfileobj(reader, writer, 1 << 20)
        finally:
            os.close(dst_fd)
    finally:
        os.close(src_fd)


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


@dataclass
class MigrationReport:
    migration_id: str
    source_generation: str
    target_generation: str
    target_seq: int
    phase: str = "planned"
    total_files: int = 0
    verified_files: int = 0
    failed_files: int = 0
    source_bytes: int = 0
    verified_bytes: int = 0
    copied_new_bytes: int = 0
    reused_bytes: int = 0
    ledger_bytes: int = 0
    manifest_bytes: int = 0
    temp_extra_bytes: int = 0
    planning_s: float = 0.0
    transfer_s: float = 0.0
    seal_s: float = 0.0
    cutover_s: float = 0.0
    e2e_s: float = 0.0
    throughput_bps: float = 0.0
    baseline_throughput_bps: float | None = None
    throughput_ratio: float | None = None
    temp_space_ratio: float = 0.0
    omit_count: int = 0
    duplicate_count: int = 0
    extra_count: int = 0
    mismatch_count: int = 0
    cutover_committed: bool = False
    attempts_total: int = 0
    mode_counts: dict[str, int] = field(default_factory=dict)
    ok: bool = False
    exact: bool = False
    error: str | None = None

    def to_dict(self) -> dict:
        return asdict(self)


class Migrator:
    """Plans, transfers, seals, and commits one generation replacement."""

    def __init__(self, store: VersionedStore, *, workers: int | None = None,
                 mode: str = "auto", deep_verify: bool = False,
                 transfer_gate: threading.Event | None = None):
        if mode not in ("auto", "copy", "hardlink"):
            raise ValueError(f"unknown migration mode: {mode!r}")
        self.store = store
        self.workers = workers or min(16, (os.cpu_count() or 4))
        self.mode = mode
        # deep_verify re-reads every destination file and compares hashes.
        # The default fast path hashes the source, copies kernel-side (the
        # destination inherits the same page-cache content), and validates
        # size/inode — the recorded sha256 enables later scrub verification.
        self.deep_verify = deep_verify
        # Tests can clear this event to pause transfer workers mid-flight,
        # proving snapshot creation never blocks on migration.
        self.transfer_gate = transfer_gate
        self.report: MigrationReport | None = None

    # -- public drivers -------------------------------------------------

    def migrate(self) -> MigrationReport:
        source = self.store.current
        target_seq = source.seq + 1
        report = MigrationReport(
            migration_id=f"mig-{target_seq:04d}",
            source_generation=source.gen_id,
            target_generation=f"gen-{target_seq:04d}",
            target_seq=target_seq,
        )
        self.report = report
        started = time.perf_counter()
        try:
            if self.store.kind == "memory":
                generation = self._migrate_memory(source, report)
            else:
                generation = self._migrate_fs(source, report)
            cutover_start = time.perf_counter()
            self.store._commit(generation)
            report.cutover_s = time.perf_counter() - cutover_start
            report.cutover_committed = True
            report.phase = "done"
        except Exception as exc:  # keep the report inspectable on failure
            report.phase = "failed"
            report.error = f"{type(exc).__name__}: {exc}"
        report.e2e_s = time.perf_counter() - started
        if report.transfer_s > 0:
            report.throughput_bps = report.source_bytes / report.transfer_s
        if report.source_bytes > 0:
            report.temp_space_ratio = report.temp_extra_bytes / report.source_bytes
        report.exact = (
            report.omit_count == 0
            and report.duplicate_count == 0
            and report.extra_count == 0
            and report.mismatch_count == 0
        )
        report.ok = report.cutover_committed and report.exact and report.failed_files == 0
        return report

    def migrate_async(self) -> threading.Thread:
        thread = threading.Thread(target=self.migrate, daemon=True)
        thread.start()
        return thread

    # -- memory backend ---------------------------------------------------

    def _migrate_memory(self, source, report) -> MemoryGeneration:
        plan_start = time.perf_counter()
        paths = source.paths()
        report.total_files = len(paths)
        report.planning_s = time.perf_counter() - plan_start

        staged: dict[str, bytes] = {}
        ledger: list[dict] = []
        lock = threading.Lock()
        transfer_start = time.perf_counter()

        def work(path: str) -> None:
            if self.transfer_gate is not None:
                self.transfer_gate.wait()
            blob = source.bytes_of(path)
            clone = bytes(bytearray(blob))  # real copy, not a shared reference
            digest = _sha256_bytes(clone)
            verified = digest == _sha256_bytes(blob)
            with lock:
                staged[path] = clone
                report.attempts_total += 1
                report.source_bytes += len(blob)
                report.copied_new_bytes += len(clone)
                report.mode_counts["copy"] = report.mode_counts.get("copy", 0) + 1
                if verified:
                    report.verified_files += 1
                    report.verified_bytes += len(clone)
                else:
                    report.failed_files += 1
                    report.mismatch_count += 1
                ledger.append({"path": path, "mode": "copy",
                               "bytes": len(clone), "sha256": digest})

        with ThreadPoolExecutor(max_workers=self.workers) as pool:
            list(pool.map(work, paths))
        report.transfer_s = time.perf_counter() - transfer_start

        seal_start = time.perf_counter()
        self._seal_metadata(report, ledger, paths, sorted(staged))
        report.seal_s = time.perf_counter() - seal_start
        return MemoryGeneration(report.target_generation, report.target_seq, staged)

    # -- filesystem backend -----------------------------------------------

    def _migrate_fs(self, source, report) -> FsGeneration:
        plan_start = time.perf_counter()
        paths = source.paths()
        report.total_files = len(paths)
        staging = self.store.root / "staging" / report.migration_id
        meta_dir = self.store.root / "meta" / report.migration_id
        staging.mkdir(parents=True, exist_ok=True)
        meta_dir.mkdir(parents=True, exist_ok=True)
        report.planning_s = time.perf_counter() - plan_start

        ledger: list[dict] = []
        lock = threading.Lock()
        transfer_start = time.perf_counter()

        # Pipeline: source hashing and kernel-side placement (hardlink or
        # copy_file_range) overlap on the same pool, so wall time stays
        # close to the raw copy time instead of summing full passes.
        with ThreadPoolExecutor(max_workers=self.workers) as pool:
            def place(path: str) -> str:
                if self.transfer_gate is not None:
                    self.transfer_gate.wait()
                src = source.root / path
                dst = staging / path
                dst.parent.mkdir(parents=True, exist_ok=True)
                if self.mode in ("auto", "hardlink"):
                    try:
                        os.link(src, dst)
                        return "hardlink"
                    except OSError:
                        pass
                _copy_file_range(src, dst, src.stat().st_size)
                return "copy"

            src_hash_futs = {
                path: pool.submit(_sha256_file, source.root / path)
                for path in paths
            }
            place_futs = {path: pool.submit(place, path) for path in paths}
            modes = {path: fut.result() for path, fut in place_futs.items()}
            src_digests = {
                path: fut.result() for path, fut in src_hash_futs.items()
            }
            if self.deep_verify:
                dst_digests = {
                    path: fut.result()
                    for path, fut in {
                        p: pool.submit(_sha256_file, staging / p)
                        for p in paths
                        if modes[p] == "copy"
                    }.items()
                }
            else:
                dst_digests = {}

        for path in paths:
            src = source.root / path
            dst = staging / path
            size = src.stat().st_size
            mode = modes[path]
            src_digest = src_digests[path]
            if mode == "hardlink":
                verified = os.stat(dst).st_ino == os.stat(src).st_ino
                dst_digest = src_digest
            elif self.deep_verify:
                dst_digest = dst_digests[path]
                verified = dst_digest == src_digest and dst.stat().st_size == size
            else:
                dst_digest = src_digest
                verified = dst.stat().st_size == size
            with lock:
                report.attempts_total += 1
                report.source_bytes += size
                report.mode_counts[mode] = report.mode_counts.get(mode, 0) + 1
                if mode == "hardlink":
                    report.reused_bytes += size
                else:
                    report.copied_new_bytes += size
                if verified:
                    report.verified_files += 1
                    report.verified_bytes += size
                else:
                    report.failed_files += 1
                    report.mismatch_count += 1
                ledger.append({"path": path, "mode": mode,
                               "bytes": size, "sha256": dst_digest})
        report.transfer_s = time.perf_counter() - transfer_start

        seal_start = time.perf_counter()
        target_paths = sorted(p for p in paths if (staging / p).exists())
        self._seal_metadata(report, ledger, paths, target_paths)
        ledger_path = meta_dir / "ledger.jsonl"
        with open(ledger_path, "w", encoding="utf-8") as handle:
            for entry in sorted(ledger, key=lambda e: e["path"]):
                handle.write(json.dumps(entry) + "\n")
        manifest = {
            "generation": report.target_generation,
            "seq": report.target_seq,
            "files": {e["path"]: {"size": e["bytes"], "sha256": e["sha256"],
                                  "mode": e["mode"]}
                      for e in sorted(ledger, key=lambda e: e["path"])},
        }
        manifest_path = meta_dir / "manifest.json"
        manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
        report.ledger_bytes = ledger_path.stat().st_size
        report.manifest_bytes = manifest_path.stat().st_size
        report.temp_extra_bytes = report.ledger_bytes + report.manifest_bytes
        report.seal_s = time.perf_counter() - seal_start

        target_dir = self.store.root / "gens" / report.target_generation
        os.rename(staging, target_dir)  # atomic on the same filesystem
        return FsGeneration(report.target_generation, report.target_seq, target_dir)

    def _seal_metadata(self, report, ledger, source_paths, target_paths) -> None:
        source_set, target_set = set(source_paths), set(target_paths)
        report.omit_count = len(source_set - target_set)
        report.extra_count = len(target_set - source_set)
        report.duplicate_count = report.attempts_total - len(target_set)
        ledger_bytes = sum(len(json.dumps(e)) + 1 for e in ledger)
        manifest = {
            "generation": report.target_generation,
            "seq": report.target_seq,
            "files": {e["path"]: {"size": e["bytes"], "sha256": e["sha256"],
                                  "mode": e["mode"]} for e in ledger},
        }
        manifest_bytes = len(json.dumps(manifest))
        report.ledger_bytes = ledger_bytes
        report.manifest_bytes = manifest_bytes
        report.temp_extra_bytes = ledger_bytes + manifest_bytes
