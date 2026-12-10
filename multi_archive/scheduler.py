"""Process isolated scheduler for batches of archive tasks."""

import json
import multiprocessing as mp
import os
import shutil
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

from .monitor import read_rss_bytes
from .worker import (
    EXIT_MEMORY_TERMINATED,
    EXIT_QUOTA_TERMINATED,
    EXIT_SUCCESS,
)


class ArchiveScheduler:
    """Runs archive specs in isolated worker processes without shared state."""

    def __init__(self, python_executable=None, worker_timeout_seconds=300):
        self.python_executable = python_executable or sys.executable
        self.worker_timeout_seconds = worker_timeout_seconds

    def run_one(self, spec):
        """Run a single task spec in an isolated process and return a report."""
        started = time.monotonic()
        cmd = self._worker_command(spec)
        try:
            completed = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=self.worker_timeout_seconds,
                check=False,
            )
        except subprocess.TimeoutExpired:
            return self._terminated_report(spec, None, "worker timed out",
                                           time.monotonic() - started,
                                           timed_out=True)
        stdout = completed.stdout.strip().splitlines()
        try:
            result = json.loads(stdout[-1]) if stdout else {}
        except (ValueError, IndexError):
            result = {}
        returncode = completed.returncode
        memory_peak = result.get("worker_reported_rss_bytes") or read_rss_bytes()
        controlled = returncode in (EXIT_QUOTA_TERMINATED, EXIT_MEMORY_TERMINATED)
        return {
            "task_id": spec.get("task_id"),
            "status": result.get("status",
                                 "succeeded" if returncode == EXIT_SUCCESS
                                 else "failed"),
            "succeeded": returncode == EXIT_SUCCESS and bool(result.get("succeeded")),
            "controlled_termination": controlled,
            "returncode": returncode,
            "pid": None,
            "memory_peak_bytes": memory_peak,
            "memory_killed": returncode == EXIT_MEMORY_TERMINATED,
            "timed_out": False,
            "result": result or None,
            "stderr_tail": completed.stderr[-500:],
            "work_dir": spec.get("temp_root"),
            "policy": result.get("policy"),
            "elapsed_seconds": round(time.monotonic() - started, 6),
        }

    def _worker_command(self, spec):
        """Wrap the worker so priority/affinity apply before Python starts."""
        policy = spec.get("policy") or {}
        cmd = [self.python_executable, "-m", "multi_archive.worker",
               json.dumps(spec)]
        affinity = policy.get("cpu_affinity")
        if affinity:
            allowed = sorted(os.sched_getaffinity(0))
            cpus = [int(cpu) for cpu in affinity if int(cpu) in allowed]
            if cpus and shutil.which("taskset"):
                cmd = ["taskset", "-c", ",".join(str(cpu) for cpu in cpus)] + cmd
        nice_level = policy.get("nice_level")
        if nice_level is not None and shutil.which("nice"):
            cmd = ["nice", "-n", str(int(nice_level))] + cmd
        io_priority = policy.get("io_priority")
        if io_priority and shutil.which("ionice"):
            io_class = {"idle": "3", "best-effort": "2"}.get(
                str(io_priority), "3")
            cmd = ["ionice", "-c", io_class] + cmd
        return cmd

    def run_batch(self, specs, max_workers=None):
        """Run every spec; each process is fully independent."""
        if not specs:
            return []
        workers = max_workers or min(len(specs),
                                     max(1, (mp.cpu_count() or 1)))
        reports = []
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = {pool.submit(self.run_one, spec): spec for spec in specs}
            for future in as_completed(futures):
                reports.append(future.result())
        order = {spec.get("task_id"): index for index, spec in enumerate(specs)}
        reports.sort(key=lambda report: order.get(report["task_id"], 0))
        return reports

    @staticmethod
    def _terminated_report(spec, pid, reason, elapsed, timed_out=False):
        return {
            "task_id": spec.get("task_id"),
            "status": "terminated",
            "succeeded": False,
            "controlled_termination": True,
            "returncode": None,
            "pid": pid,
            "memory_peak_bytes": 0,
            "memory_killed": False,
            "timed_out": timed_out,
            "result": None,
            "stderr_tail": reason,
            "work_dir": spec.get("temp_root"),
            "policy": spec.get("policy"),
            "elapsed_seconds": round(elapsed, 6),
        }
