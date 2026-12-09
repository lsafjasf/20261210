"""Compaction planning and the per-job merge state machine."""

from __future__ import annotations

import enum
import threading
import time
from dataclasses import dataclass, field

from .lifecycle import FileState
from .store import LSMStore


class JobStatus(str, enum.Enum):
    QUEUED = "queued"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


@dataclass
class CompactionJob:
    job_id: int
    shard: int
    input_level: int
    output_level: int
    input_files: list[int]
    output_file: int | None = None
    status: JobStatus = JobStatus.QUEUED
    bytes_in: int = 0
    bytes_out: int = 0
    queued_at: float = field(default_factory=time.monotonic)
    started_at: float | None = None
    finished_at: float | None = None
    error: str | None = None


def plan_adjacent_level(
    store: LSMStore,
    input_level: int,
    files_per_job: int,
    next_job_id: int,
) -> list[CompactionJob]:
    """Plan one adjacent-level compaction per shard.

    A shard is eligible when it has at least ``files_per_job`` active files at
    ``input_level``. All eligible inputs for a shard are merged into one file at
    the next level, which keeps file ownership disjoint across planned jobs.
    """
    jobs: list[CompactionJob] = []
    job_id = next_job_id
    for shard in range(store.shard_count):
        candidates = store.manifest.active_level_files(shard, input_level)
        if len(candidates) < files_per_job:
            continue
        candidates.sort(key=lambda table: table.file_id)
        inputs = candidates[:files_per_job]
        jobs.append(
            CompactionJob(
                job_id=job_id,
                shard=shard,
                input_level=input_level,
                output_level=input_level + 1,
                input_files=[table.file_id for table in inputs],
                bytes_in=sum(table.size_bytes for table in inputs),
            )
        )
        job_id += 1
    return jobs


def run_job(
    store: LSMStore,
    job: CompactionJob,
    temp_peak: list[int],
    temp_lock: threading.Lock,
) -> None:
    """Execute one compaction job end to end.

    Order of operations (queries stay correct throughout):
    1. Merge inputs into a new TEMP file; reads keep using the old ACTIVE files.
    2. Publish the output ACTIVE, then retire the inputs in the same manifest
       critical section so the two views never overlap inconsistently.

    Temp-space admission is handled by the orchestrator before this runs.
    """
    job.started_at = time.monotonic()
    job.status = JobStatus.RUNNING
    manifest = store.manifest
    try:
        with manifest.lock:
            inputs = [manifest.get(file_id) for file_id in job.input_files]
        store.simulate_io(job.bytes_in)
        merged, size_bytes = store.merge_payloads(inputs)

        with manifest.lock:
            output = store.write_compaction_temp(
                shard=job.shard,
                level=job.output_level,
                merged=merged,
                size_bytes=size_bytes,
                job_id=job.job_id,
                parents=job.input_files,
            )
            current_temp = manifest.temp_bytes()

        with temp_lock:
            temp_peak[0] = max(temp_peak[0], current_temp)

        with manifest.lock:
            store.publish_temp(output)
            for table in inputs:
                manifest.transition(table.file_id, FileState.RETIRED)

        job.output_file = output.file_id
        job.bytes_out = size_bytes
        job.status = JobStatus.SUCCEEDED
        job.finished_at = time.monotonic()
    except Exception as exc:  # pragma: no cover - defensive failure path
        job.status = JobStatus.FAILED
        job.error = str(exc)
        job.finished_at = time.monotonic()
        raise
