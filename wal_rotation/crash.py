"""Real subprocess kill matrix for online rotation crash recovery."""

from __future__ import annotations

import os
import shutil
import subprocess
import signal
import sys
import time
from pathlib import Path

from .recovery import recover_root
from .wal import WalRoller

REPO_ROOT = Path(__file__).resolve().parent.parent


def run_kill_recovery(
    workdir: str | os.PathLike[str],
    case_id: int,
    *,
    duration_seconds: float = 0.4,
    recovery_budget_seconds: float = 5.0,
) -> dict:
    work = Path(workdir)
    work.mkdir(parents=True, exist_ok=True)
    root = work / f"crash-{case_id:02d}"
    log_path = work / f"crash-{case_id:02d}.log"
    shutil.rmtree(root, ignore_errors=True)
    root.mkdir(parents=True)

    env = os.environ.copy()
    existing_pythonpath = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = str(REPO_ROOT) + (
        os.pathsep + existing_pythonpath if existing_pythonpath else ""
    )

    with open(log_path, "wb") as log_file:
        process = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "wal_rotation.crash_worker",
                "--root",
                str(root),
            ],
            cwd=str(REPO_ROOT),
            env=env,
            stdout=log_file,
            stderr=subprocess.STDOUT,
        )
        time.sleep(duration_seconds)
        process.kill()
        return_code = process.wait(timeout=10)

    recovery_started = time.perf_counter()
    report = recover_root(str(root), repair_torn=True)
    recovery_seconds = time.perf_counter() - recovery_started

    post_crash_lsn = None
    reopen_error = None
    try:
        reopened = WalRoller(str(root), fsync=True)
        post_record = reopened.append(b"post-crash-continuation")
        post_crash_lsn = post_record.lsn
        reopened.close()
    except BaseException as exc:  # reported as a failed crash case
        reopen_error = f"{type(exc).__name__}: {exc}"

    log_tail = ""
    try:
        log_tail = log_path.read_text(encoding="utf-8", errors="replace")[-2000:]
    except OSError:
        pass

    lsn_contiguous = report.lsn_sequence_ok()
    expected_post_lsn = report.record_count + 1
    checks = {
        "process_killed": return_code == -signal.SIGKILL,
        "recovery_ok": report.ok,
        "lsn_contiguous": lsn_contiguous,
        "records_present": report.record_count > 0,
        "recovery_within_5_seconds": recovery_seconds <= recovery_budget_seconds,
        "reopen_and_append_ok": reopen_error is None
        and post_crash_lsn == expected_post_lsn,
    }
    return {
        "case_id": case_id,
        "root": str(root),
        "log": str(log_path),
        "kill_duration_seconds": duration_seconds,
        "returncode": return_code,
        "record_count": report.record_count,
        "segment_count": len(report.segment_ids),
        "truncated_bytes": report.truncated_bytes,
        "recovery_seconds": round(recovery_seconds, 6),
        "post_crash_lsn": post_crash_lsn,
        "expected_post_crash_lsn": expected_post_lsn,
        "errors": report.errors,
        "reopen_error": reopen_error,
        "log_tail": log_tail,
        "checks": checks,
        "passed": all(checks.values()),
    }


def run_crash_matrix(
    workdir: str | os.PathLike[str],
    *,
    cases: int = 3,
    duration_seconds: float = 0.35,
) -> dict:
    results = [
        run_kill_recovery(
            workdir,
            case_id + 1,
            duration_seconds=duration_seconds + case_id * 0.05,
        )
        for case_id in range(max(1, cases))
    ]
    max_recovery = max(result["recovery_seconds"] for result in results)
    passed = all(result["passed"] for result in results)
    return {
        "passed": passed,
        "cases": len(results),
        "max_recovery_seconds": round(max_recovery, 6),
        "recovery_budget_seconds": 5.0,
        "results": results,
        "checks": {
            "all_kill_cases_recover": passed,
            "max_recovery_within_5_seconds": max_recovery <= 5.0,
        },
    }
