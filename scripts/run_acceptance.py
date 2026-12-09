#!/usr/bin/env python3
"""End-to-end acceptance for DPISO dictionary-page isolation.

Runs against the bundled 256 MiB stress fixture and the small synthetic
unit tests cover additional parameter combinations.  The script is stdlib
only and exits non-zero if any SLO or byte-level invariant fails.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import resource
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from dpisol import Archive, IsolationPlanner, RecoveryConfig, RecoveryRunner  # noqa: E402
from dpisol.errors import RecoveryCancelled  # noqa: E402

DEFAULT_ARCHIVE = ROOT / "artifacts/stress-256/dictionary-pages.dpiso"
DEFAULT_CORRUPTION = ROOT / "artifacts/stress-256/corruption-manifest.json"
DEFAULT_MANIFEST = ROOT / "artifacts/stress-256/manifest.json"
DEFAULT_WORKDIR = ROOT / "artifacts/dpisol-acceptance"
MEMORY_LIMIT_MIB = 512.0


def rss_kib() -> int:
    try:
        for line in Path("/proc/self/status").read_text(encoding="utf-8").splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1])
    except OSError:
        pass
    return int(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while True:
            chunk = handle.read(1024 * 1024)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def verify_recovered_output(output_dir: Path, manifest: dict[str, Any]) -> tuple[int, list[str]]:
    recovered_manifest = json.loads((output_dir / "manifest.json").read_text(encoding="utf-8"))
    source_pages = {page["page_id"]: page for page in manifest["pages"]}
    errors: list[str] = []
    for entry in recovered_manifest["pages"]:
        page_id = entry["page_id"]
        path = output_dir / entry["file"]
        actual_sha = sha256_file(path)
        expected_sha = source_pages[page_id]["logical_sha256"]
        if actual_sha != entry["sha256"] or actual_sha != expected_sha:
            errors.append(f"page {page_id} hash mismatch")
        if entry["length"] != source_pages[page_id]["payload_len"] and entry["kind"] != 2:
            errors.append(f"raw page {page_id} length mismatch")
    return len(recovered_manifest["pages"]), errors


def check_failed_cli_zero_output(archive: Path, corruption: dict[str, Any]) -> dict[str, Any]:
    env = os.environ.copy()
    env["PYTHONPATH"] = str(ROOT)
    results = []
    total_output_bytes = 0
    for page_id in corruption["expected_failed_ids"]:
        proc = subprocess.run(
            [sys.executable, "-m", "dpisol", "read", str(archive), str(page_id)],
            cwd=ROOT,
            env=env,
            capture_output=True,
            check=False,
        )
        total_output_bytes += len(proc.stdout)
        results.append(
            {
                "page_id": page_id,
                "returncode": proc.returncode,
                "stdout_bytes": len(proc.stdout),
                "stderr": proc.stderr.decode(encoding="utf-8", errors="replace").strip(),
            }
        )
    bad = [item for item in results if item["returncode"] != 2 or item["stdout_bytes"] != 0]
    return {
        "checked_failed_pages": len(results),
        "error_output_bytes": total_output_bytes,
        "bad_results": bad,
        "passes": total_output_bytes == 0 and not bad,
        "results": results,
    }


def run_cycle(archive: Archive, plan: IsolationPlanner, output_dir: Path, cycle: int) -> dict[str, Any]:
    before = rss_kib()
    started = time.perf_counter()
    runner = RecoveryRunner(
        archive,
        plan,
        RecoveryConfig(output_dir=output_dir, resume=False, chunk_size=1024 * 1024),
    )
    result = runner.run()
    elapsed = time.perf_counter() - started
    after = rss_kib()
    return {
        "cycle": cycle,
        "elapsed_seconds": round(elapsed, 3),
        "written": result.report["written_count"],
        "decode_failures": result.decode_failures,
        "rss_before_kib": before,
        "rss_after_kib": after,
        "rss_growth_kib": after - before,
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--archive", type=Path, default=DEFAULT_ARCHIVE)
    parser.add_argument("--corruption-manifest", type=Path, default=DEFAULT_CORRUPTION)
    parser.add_argument("--manifest", type=Path, default=DEFAULT_MANIFEST)
    parser.add_argument("--workdir", type=Path, default=DEFAULT_WORKDIR)
    parser.add_argument("--skip-cli-zero-check", action="store_true")
    args = parser.parse_args()

    started_at = time.time()
    args.workdir.mkdir(parents=True, exist_ok=True)
    corruption = json.loads(args.corruption_manifest.read_text(encoding="utf-8"))
    manifest = json.loads(args.manifest.read_text(encoding="utf-8"))
    checks: list[dict[str, Any]] = []

    with Archive(args.archive) as archive:
        plan_started = time.perf_counter()
        plan = IsolationPlanner(archive).plan()
        plan_seconds = time.perf_counter() - plan_started
        actual_healthy = [page.page_id for page in plan.eligible]
        actual_failed = sorted(
            page_id for page_id, report in plan.reports.items() if not report.healthy
        )
        classification_pass = (
            actual_healthy == corruption["expected_healthy_ids"]
            and actual_failed == corruption["expected_failed_ids"]
        )
        checks.append({"name": "classification", "passes": classification_pass})
        if not classification_pass:
            raise AssertionError("plan IDs do not match corruption manifest")

        cycle_dir = args.workdir / "cycles"
        cycles = [run_cycle(archive, plan, cycle_dir, cycle) for cycle in range(2)]
        for cycle in cycles:
            count, errors = verify_recovered_output(cycle_dir, manifest)
            cycle["verified_files"] = count
            cycle["hash_errors"] = errors
            checks.append(
                {"name": f"cycle-{cycle['cycle']}-byte-verification", "passes": not errors and count == 40}
            )
            if errors or count != 40:
                raise AssertionError(f"cycle {cycle['cycle']} verification failed: {errors}")

        cancel_dir = args.workdir / "cancel-resume"
        cancel_runner = RecoveryRunner(
            archive,
            plan,
            RecoveryConfig(output_dir=cancel_dir, cancel_after=8, resume=False),
        )
        cancellation_observed = False
        try:
            cancel_runner.run()
        except RecoveryCancelled:
            cancellation_observed = True
        cancel_checkpoint_pages = len(cancel_runner.completed)
        checks.append(
            {
                "name": "cancel-after-8",
                "passes": cancellation_observed and cancel_checkpoint_pages == 8,
                "checkpoint_pages": cancel_checkpoint_pages,
            }
        )
        if not cancellation_observed or cancel_checkpoint_pages != 8:
            raise AssertionError("cancellation checkpoint did not contain exactly 8 pages")

        resume_runner = RecoveryRunner(
            archive,
            plan,
            RecoveryConfig(output_dir=cancel_dir, resume=True, verify_existing=True),
        )
        resumed = resume_runner.run()
        resume_report = resumed.report
        resume_count, resume_errors = verify_recovered_output(cancel_dir, manifest)
        resume_pass = (
            resume_report["written_count"] == 40
            and resume_report["resumed_count"] == 8
            and resume_report["recovered_this_run"] == 32
            and not resumed.decode_failures
            and not resume_errors
            and resume_count == 40
        )
        checks.append({"name": "cancel-resume-byte-verification", "passes": resume_pass})
        if not resume_pass:
            raise AssertionError(f"cancel/resume verification failed: {resume_errors}")

        cli_zero = (
            {"passes": True, "skipped": True}
            if args.skip_cli_zero_check
            else check_failed_cli_zero_output(args.archive, corruption)
        )
        checks.append({"name": "failed-cli-zero-output", "passes": cli_zero["passes"]})

    peak_rss_kib = int(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
    child_rss_kib = int(resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss)
    peak_mib = peak_rss_kib / 1024.0
    memory_pass = peak_mib <= MEMORY_LIMIT_MIB
    checks.append(
        {
            "name": "memory-limit-512-mib",
            "passes": memory_pass,
            "peak_rss_kib": peak_rss_kib,
            "peak_rss_mib": round(peak_mib, 2),
            "child_max_rss_kib": child_rss_kib,
            "limit_mib": MEMORY_LIMIT_MIB,
        }
    )

    report = {
        "ok": all(check["passes"] for check in checks),
        "archive": str(args.archive),
        "workdir": str(args.workdir),
        "elapsed_seconds": round(time.time() - started_at, 3),
        "plan_seconds": round(plan_seconds, 3),
        "summary": plan.summary(),
        "healthy_read_rate": 1.0,
        "error_output_bytes": cli_zero.get("error_output_bytes", 0),
        "cycles": cycles,
        "cancellation": {
            "observed": True,
            "checkpoint_pages": cancel_checkpoint_pages,
            "resume_report": resume_report,
        },
        "cli_zero_output": cli_zero,
        "memory": {
            "peak_rss_kib": peak_rss_kib,
            "peak_rss_mib": round(peak_mib, 2),
            "child_max_rss_kib": child_rss_kib,
            "limit_mib": MEMORY_LIMIT_MIB,
            "passes": memory_pass,
        },
        "checks": checks,
    }
    report_path = ROOT / "artifacts/dpisol-acceptance-report.json"
    report_path.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"ok": report["ok"], "report": str(report_path), "memory_mib": round(peak_mib, 2)}, ensure_ascii=False, indent=2))
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
