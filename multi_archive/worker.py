"""Isolated archive worker executed in a separate process."""

import argparse
import json
import os
import resource
import sys

from .archiver import ArchiveTask, run_archive_task
from .errors import MemoryLimitError, QuotaExceededError
from .monitor import read_rss_bytes
from .policy import QuotaConfig

EXIT_SUCCESS = 0
EXIT_GENERAL_ERROR = 1
EXIT_QUOTA_TERMINATED = 3
EXIT_MEMORY_TERMINATED = 4


def apply_scheduling_policy(policy):
    """Lower process priority and pin CPUs so healthy neighbors stay fast."""
    applied = {"nice_level": None, "io_priority": None, "cpu_affinity": None}
    if not policy:
        return applied
    nice_level = policy.get("nice_level")
    if nice_level is not None:
        try:
            os.nice(int(nice_level))
            applied["nice_level"] = int(nice_level)
        except (OSError, PermissionError):
            pass
    io_priority = policy.get("io_priority")
    if io_priority:
        try:
            import psutil  # type: ignore

            psutil.Process().ionice(psutil.IOPRIO_CLASS_IDLE)
            applied["io_priority"] = "idle"
        except Exception:
            # Linux ioprio_set is not exposed by the stdlib; best effort via CLI.
            applied["io_priority"] = _ionice_cli(io_priority)
    affinity = policy.get("cpu_affinity")
    if affinity:
        try:
            os.sched_setaffinity(0, set(int(cpu) for cpu in affinity))
            applied["cpu_affinity"] = sorted(os.sched_getaffinity(0))
        except OSError:
            pass
    return applied


def _ionice_cli(level):
    """Apply an idle/best-effort I/O class through the ionice utility."""
    try:
        import subprocess

        cls = {"idle": 3, "best-effort": 2}.get(level, 3)
        subprocess.run(["ionice", "-c", str(cls), "-p", str(os.getpid())],
                       check=False, stdout=subprocess.DEVNULL,
                       stderr=subprocess.DEVNULL)
        return level
    except OSError:
        return None


def apply_memory_rlimit(limit_bytes):
    """Bound the worker address space; RSS stays below the configured limit."""
    if not limit_bytes:
        return
    soft = int(limit_bytes)
    hard = max(soft, int(resource.getrlimit(resource.RLIMIT_AS)[1])
               if resource.getrlimit(resource.RLIMIT_AS)[1] != resource.RLIM_INFINITY
               else soft)
    try:
        resource.setrlimit(resource.RLIMIT_AS, (soft, hard))
    except (ValueError, OSError):
        pass


def run_spec(spec):
    config = QuotaConfig.from_dict(spec.get("config"))
    config.validate()
    policy = apply_scheduling_policy(spec.get("policy"))
    apply_memory_rlimit(config.memory_limit_bytes)
    task = ArchiveTask(
        task_id=spec["task_id"],
        source=spec["source"],
        output_path=spec["output_path"],
        depth=spec["depth"],
        config=config,
        temp_root=spec.get("temp_root"),
    )
    result = run_archive_task(
        task, use_staging_temp=bool(spec.get("use_staging_temp")))
    result["policy"] = policy
    result["worker_pid"] = os.getpid()
    result["worker_reported_rss_bytes"] = read_rss_bytes()
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description="MLA isolated archive worker")
    parser.add_argument("spec", nargs="?",
                        help="task spec JSON inline, or a path to a spec JSON file")
    args = parser.parse_args(argv)
    if args.spec:
        if args.spec.lstrip().startswith("{"):
            spec = json.loads(args.spec)
        else:
            with open(args.spec, "r", encoding="utf-8") as stream:
                spec = json.load(stream)
    else:
        spec = json.load(sys.stdin)
    try:
        result = run_spec(spec)
    except MemoryLimitError as error:
        result = {"task_id": spec.get("task_id"), "status": "terminated",
                  "succeeded": False, "error": error.to_dict(),
                  "policy": _preapplied_policy(spec)}
        print(json.dumps(result), flush=True)
        return EXIT_MEMORY_TERMINATED
    except QuotaExceededError as error:
        result = {"task_id": spec.get("task_id"), "status": "terminated",
                  "succeeded": False, "error": error.to_dict(),
                  "policy": _preapplied_policy(spec)}
        print(json.dumps(result), flush=True)
        return EXIT_QUOTA_TERMINATED
    print(json.dumps(result), flush=True)
    return EXIT_SUCCESS if result.get("succeeded") else EXIT_QUOTA_TERMINATED


def _preapplied_policy(spec):
    try:
        return apply_scheduling_policy(spec.get("policy"))
    except Exception:
        return None


if __name__ == "__main__":
    sys.exit(main())
