from __future__ import annotations

import json
import os
import resource
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from compaction import CompactionConfig, Store  # noqa: E402


def _peak_rss_mb() -> float:
    return resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss / 1024


def _child_rss_bytes(pid: int) -> int:
    try:
        with open(f"/proc/{pid}/status", "r", encoding="ascii") as handle:
            for line in handle:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) * 1024
    except (OSError, ValueError, IndexError):
        return 0


def _run_with_rss(command: list[str]) -> tuple[subprocess.CompletedProcess[str], int]:
    process = subprocess.Popen(
        command,
        cwd=ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    peak = 0

    def monitor() -> None:
        nonlocal peak
        while process.poll() is None:
            peak = max(peak, _child_rss_bytes(process.pid))
            time.sleep(0.01)

    thread = threading.Thread(target=monitor, daemon=True)
    thread.start()
    stdout, stderr = process.communicate(timeout=660)
    thread.join(timeout=0.2)
    return (
        subprocess.CompletedProcess(command, process.returncode, stdout, stderr),
        peak,
    )


def _populate(root: Path) -> tuple[dict[str, str], int]:
    store = Store(root, create=True)
    expected: dict[str, str] = {}
    changes_total = 0
    for batch in range(120):
        changes: list[tuple[str, str | None]] = []
        for offset in range(1000):
            key = f"account:{((batch * 7919) + offset) % 20000:05d}"
            if (batch + offset) % 23 == 0:
                changes.append((key, None))
                expected.pop(key, None)
            else:
                value = f"{batch}:{offset}:" + ("audit-record-" * 31)
                changes.append((key, value))
                expected[key] = value
        changes_total += len(changes)
        store.write_batch(changes)
    return expected, changes_total


def _output_records(root: Path) -> tuple[list[str], list[str]]:
    store = Store(root)
    manifest = store.load_manifest()
    keys: list[str] = []
    deleted: list[str] = []
    for segment in manifest.segments:
        if segment.kind != "version":
            continue
        for relative in segment.files:
            with open(store.resolve(relative), "rb") as handle:
                for line in handle:
                    record = json.loads(line)
                    keys.append(record["key"])
                    if record["op"] != "put":
                        deleted.append(record["key"])
    return keys, deleted


def main() -> int:
    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp)
        expected, changes_total = _populate(root)
        input_bytes = sum(path.stat().st_size for path in (root / "segments").iterdir())
        command = [
            sys.executable,
            "-m",
            "compaction",
            "compact",
            str(root),
            "--part-bytes",
            str(512 * 1024),
        ]
        crashes = 0
        for _ in range(3):
            process, _ = _run_with_rss(
                command + ["--crash-at", "part_checkpointed", "--crash-after", "2"]
            )
            if process.returncode != 197:
                print(process.stdout)
                print(process.stderr, file=sys.stderr)
                print("expected deterministic hard exit (197)", file=sys.stderr)
                return 1
            if Store(root).visible_items() != expected:
                print("manifest was not a complete pre-commit snapshot", file=sys.stderr)
                return 1
            crashes += 1
        started = time.monotonic()
        final, recovery_peak = _run_with_rss(command)
        elapsed = time.monotonic() - started
        if final.returncode != 0:
            print(final.stdout)
            print(final.stderr, file=sys.stderr)
            return 1
        result = json.loads(final.stdout)
        visible = Store(root).visible_items()
        keys, deleted = _output_records(root)
        zombie = sorted(set(expected).intersection(deleted))
        duplicate_count = len(keys) - len(set(keys))
        manifest = Store(root).load_manifest()
        worker_limit = max(1, (os.cpu_count() or 2) // 2)
        peak_mb = max(recovery_peak / (1024 * 1024), _peak_rss_mb())
        checks = {
            "visible_exact": visible == expected,
            "zombie_deleted_keys": len(zombie),
            "duplicate_output_keys": duplicate_count,
            "single_visible_version": int(
                len(manifest.segments) == 1
                and manifest.segments[0].kind == "version"
            ),
            "recovery_within_600s": int(elapsed <= 600),
            "workers_at_most_50pct": int(result["effective_workers"] <= worker_limit),
            "rss_within_512mb": int(peak_mb <= 512),
        }
        summary = {
            "changes": changes_total,
            "logical_keys": len(expected),
            "input_mb": round(input_bytes / (1024 * 1024), 2),
            "output_keys": len(keys),
            "crashes": crashes,
            "recovery_seconds": round(elapsed, 3),
            "peak_child_rss_mb": round(peak_mb, 2),
            "worker_limit": worker_limit,
            "result": result,
            "checks": checks,
        }
        print(json.dumps(summary, indent=2, sort_keys=True))
        failed = [
            name
            for name, value in checks.items()
            if (value != 0 if name in ("zombie_deleted_keys", "duplicate_output_keys") else value != 1)
        ]
        if failed:
            print(f"FAILED CHECKS: {', '.join(failed)}", file=sys.stderr)
            return 1
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
