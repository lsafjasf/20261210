"""Online compaction orchestrator.

The orchestrator runs multiple disjoint compaction groups in parallel behind a
bounded thread pool, enforces the temporary-space budget at admission time, and
deletes retired files only after their retention window elapses.
"""

from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor

from .compaction import (
    CompactionJob,
    JobStatus,
    run_job,
)
from .lifecycle import FileState
from .store import LSMStore


class CompactionOrchestrator:
    def __init__(
        self,
        store: LSMStore,
        max_parallel_groups: int = 3,
        temp_space_limit_ratio: float = 0.15,
        retention_seconds: float = 120.0,
    ) -> None:
        self.store = store
        self.max_parallel_groups = max_parallel_groups
        self.temp_space_limit_ratio = temp_space_limit_ratio
        self.retention_seconds = retention_seconds
        self.jobs: list[CompactionJob] = []
        self.temp_peak = [0]
        self.temp_rejections = 0
        self.max_active_groups = 0
        self._active_groups = 0
        self._reserved_temp_bytes = 0
        self._metric_lock = threading.Lock()
        self._stop_reaper = threading.Event()
        self._reaper_thread: threading.Thread | None = None

    def temp_limit_bytes(self) -> int:
        active_bytes = self.store.manifest.current_snapshot().active_bytes
        return max(1, int(active_bytes * self.temp_space_limit_ratio))

    def start_reaper(self, poll_interval: float = 0.01) -> None:
        if self._reaper_thread is not None:
            return
        self._reaper_thread = threading.Thread(
            target=self._reap_loop,
            args=(poll_interval,),
            name="compaction-reaper",
            daemon=True,
        )
        self._reaper_thread.start()

    def stop_reaper(self) -> None:
        self._stop_reaper.set()
        if self._reaper_thread is not None:
            self._reaper_thread.join(timeout=5.0)
            self._reaper_thread = None

    def _reap_loop(self, poll_interval: float) -> None:
        while not self._stop_reaper.is_set():
            self.reap_once()
            self._stop_reaper.wait(poll_interval)

    def reap_once(self) -> int:
        """Delete every RETIRED file whose retention window has elapsed."""
        now = time.monotonic()
        deleted = 0
        manifest = self.store.manifest
        with manifest.lock:
            retired = [
                table
                for table in manifest.all_files()
                if table.state is FileState.RETIRED
                and table.retired_at is not None
                and now - table.retired_at >= self.retention_seconds
            ]
            for table in retired:
                manifest.transition(table.file_id, FileState.DELETED)
                deleted += 1
        return deleted

    def force_reap_all(self) -> None:
        """Used by tests/benchmarks to drain retained files deterministically."""
        manifest = self.store.manifest
        while True:
            with manifest.lock:
                retired = [table for table in manifest.all_files() if table.state is FileState.RETIRED]
                if not retired:
                    return
                for table in retired:
                    manifest.transition(table.file_id, FileState.DELETED)

    def submit(self, jobs: list[CompactionJob]) -> None:
        self.jobs.extend(jobs)

    def run_to_completion(self) -> None:
        pending = [job for job in self.jobs if job.status is JobStatus.QUEUED]
        if not pending:
            return
        with ThreadPoolExecutor(
            max_workers=self.max_parallel_groups,
            thread_name_prefix="compaction",
        ) as pool:
            futures = [pool.submit(self._run_with_admission, job) for job in pending]
            for future in futures:
                future.result()

    def _run_with_admission(self, job: CompactionJob) -> None:
        while True:
            limit = self.temp_limit_bytes()
            with self.store.manifest.lock:
                reserved = self._reserved_temp_bytes
                # Reserve the slot while checking so two threads cannot both
                # pass before either registers its TEMP file. A single
                # in-flight job is always admitted to avoid oversized deadlock.
                if reserved == 0 or reserved + job.bytes_in <= limit:
                    self._reserved_temp_bytes = reserved + job.bytes_in
                    break
            self.temp_rejections += 1
            time.sleep(0.002)

        with self._metric_lock:
            self._active_groups += 1
            self.max_active_groups = max(self.max_active_groups, self._active_groups)
        try:
            run_job(
                store=self.store,
                job=job,
                temp_peak=self.temp_peak,
                temp_lock=self._metric_lock,
            )
        finally:
            with self.store.manifest.lock:
                self._reserved_temp_bytes = max(0, self._reserved_temp_bytes - job.bytes_in)
            with self._metric_lock:
                self._active_groups -= 1

    def succeeded(self) -> list[CompactionJob]:
        return [job for job in self.jobs if job.status is JobStatus.SUCCEEDED]

    def failed(self) -> list[CompactionJob]:
        return [job for job in self.jobs if job.status is JobStatus.FAILED]
