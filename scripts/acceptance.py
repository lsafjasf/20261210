#!/usr/bin/env python3
"""Deterministic acceptance suite for the marker-free rpath sampler.

The script builds the Go tracer and a normal C request workload, exercises
ptrace collection, checks the quantitative gates from the task statement,
and writes artifacts/rpath-acceptance/acceptance-report.json.
"""

from __future__ import annotations

import json
import os
import shutil
import signal
import statistics
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRATCH = ROOT / ".scratch" / "acceptance"
ART = ROOT / "artifacts" / "rpath-acceptance"
TRACER = SCRATCH / "rpath"
FIXTURE = SCRATCH / "block_calls"
DATA = ROOT / "testdata" / "fixture-data.txt"

GO = shutil.which("go") or "/home/hj/.local/bin/go"
GCC = shutil.which("gcc") or "/usr/bin/gcc"


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def run(cmd: list[str], *, timeout: int = 120, env: dict[str, str] | None = None,
        cwd: Path = ROOT) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        cmd, cwd=cwd, env=env, text=True, capture_output=True,
        timeout=timeout, check=False,
    )


def go_env() -> dict[str, str]:
    env = os.environ.copy()
    env["GOTOOLCHAIN"] = "local"
    env["GOCACHE"] = str(SCRATCH / "gocache")
    env["GOTMPDIR"] = str(SCRATCH / "tmp")
    env["TMPDIR"] = str(SCRATCH / "tmp")
    SCRATCH.joinpath("tmp").mkdir(parents=True, exist_ok=True)
    return env


def leaf_counts(profile_path: Path) -> dict[str, int]:
    counts: dict[str, int] = {}
    if not profile_path.exists():
        return counts
    tree = json.loads(profile_path.read_text(encoding="utf-8"))

    def walk(node: dict) -> None:
        for name, child in node.get("children", {}).items():
            if name.startswith("syscall:"):
                key = name[len("syscall:"):]
                counts[key] = counts.get(key, 0) + int(child.get("count", 0))
            walk(child)

    walk(tree)
    return counts


def read_metrics(out: Path) -> dict:
    path = out / "run-metrics.json"
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}


def fixture_args(requests: int, block_ms: int) -> list[str]:
    return [str(FIXTURE), *fixture_cli_args(requests, block_ms)]


def fixture_cli_args(requests: int, block_ms: int) -> list[str]:
    return ["--requests", str(requests), "--block-ms", str(block_ms),
            "--data", str(DATA)]


def run_traced(name: str, requests: int, block_ms: int, *, duration: str = "0",
               interval: str = "100ms", timeout: int = 60,
               capture: bool = True) -> dict:
    out = ART / name
    out.mkdir(parents=True, exist_ok=True)
    cmd = [str(TRACER), "-exe", str(FIXTURE),
           "-duration", duration, "-report-interval", interval, "-out", str(out),
           "--", *fixture_cli_args(requests, block_ms)]
    started = time.monotonic()
    if capture:
        proc = run(cmd, timeout=timeout)
    else:
        proc = subprocess.run(cmd, cwd=ROOT, text=True,
                              stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                              stderr=subprocess.DEVNULL, timeout=timeout, check=False)
    wall = time.monotonic() - started
    return {
        "name": name, "rc": proc.returncode, "wall_s": wall,
        "stdout": (proc.stdout or "")[-4000:], "stderr": (proc.stderr or "")[-8000:],
        "out": str(out), "metrics": read_metrics(out),
        "leaf_counts": leaf_counts(out / "profile.json"),
        "summary": (out / "summary.txt").read_text(encoding="utf-8", errors="replace")
        if (out / "summary.txt").exists() else "",
        "folded": (out / "profile.folded").read_text(encoding="utf-8", errors="replace")
        if (out / "profile.folded").exists() else "",
    }


def run_fixture_baseline(requests: int, block_ms: int) -> dict:
    started = time.monotonic()
    proc = run(fixture_args(requests, block_ms), timeout=60)
    return {"rc": proc.returncode, "wall_s": time.monotonic() - started,
            "stdout": proc.stdout[-2000:], "stderr": proc.stderr[-4000:]}


def rss_kib(pid: int) -> int | None:
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1])
    except (OSError, ValueError, IndexError):
        return None
    return None


def terminate_pid(pid: int) -> None:
    try:
        os.kill(pid, signal.SIGTERM)
    except ProcessLookupError:
        return
    deadline = time.time() + 2
    while time.time() < deadline and Path(f"/proc/{pid}").exists():
        time.sleep(0.05)
    if Path(f"/proc/{pid}").exists():
        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass


def check(name: str, ok: bool, detail: object = "") -> dict:
    result = {"name": name, "passed": bool(ok), "detail": detail}
    print(f"[{'PASS' if ok else 'FAIL'}] {name} {detail if not ok else ''}")
    return result


def main() -> int:
    SCRATCH.mkdir(parents=True, exist_ok=True)
    ART.mkdir(parents=True, exist_ok=True)
    checks: list[dict] = []
    report: dict = {"generated_at": utc_now(), "root": str(ROOT)}

    test_proc = run([GO, "test", "./..."], env=go_env(), timeout=180)
    report["go_test"] = {"rc": test_proc.returncode, "output": (test_proc.stdout + test_proc.stderr)[-12000:]}
    checks.append(check("go_unit_tests", test_proc.returncode == 0, test_proc.stderr[-2000:]))

    build_proc = run([GO, "build", "-o", str(TRACER), "./cmd/rpath"], env=go_env(), timeout=180)
    report["tracer_build"] = {"rc": build_proc.returncode, "stderr": build_proc.stderr[-4000:]}
    checks.append(check("tracer_build", build_proc.returncode == 0 and TRACER.exists(), build_proc.stderr[-2000:]))

    gcc_proc = run([GCC, "-std=c11", "-O2", "-Wall", "-Wextra",
                    "-fno-omit-frame-pointer", "-o", str(FIXTURE), "cmd/fixture/block_calls.c"],
                   timeout=120, env=go_env())
    report["fixture_build"] = {"rc": gcc_proc.returncode, "stderr": gcc_proc.stderr[-4000:]}
    checks.append(check("fixture_build", gcc_proc.returncode == 0 and FIXTURE.exists(), gcc_proc.stderr[-2000:]))
    if not all(c["passed"] for c in checks):
        write_report(report, checks)
        return 1

    coverage = run_traced("coverage", 12, 50)
    counts = coverage["leaf_counts"]
    actual = dict(counts)
    actual["unlink_family"] = counts.get("unlink", 0) + counts.get("unlinkat", 0)
    expected = {"clock_nanosleep": 12, "openat": 24, "read": 12, "write": 12,
                "close": 24, "unlink_family": 12}
    covered = sum(1 for key, minimum in expected.items() if actual.get(key, 0) >= minimum)
    coverage_ratio = covered / len(expected)
    report["coverage"] = coverage
    checks.append(check("coverage_100_percent", coverage_ratio == 1.0,
                        {"counts": counts, "actual": actual, "expected": expected,
                         "ratio": coverage_ratio}))
    checks.append(check("readable_path_within_10s", coverage["rc"] == 0 and coverage["wall_s"] < 10
                        and "外部调用事件总数" in coverage["summary"]
                        and "syscall:clock_nanosleep" in coverage["folded"]
                        and json.loads((ART / "coverage" / "profile.json").read_text()) is not None,
                        {"wall_s": coverage["wall_s"], "rc": coverage["rc"]}))
    checks.append(check("coverage_clock_latency",
                        counts.get("clock_nanosleep", 0) == 12 and
                        coverage["metrics"].get("events", 0) >= 100,
                        {"counts": counts, "metrics": coverage["metrics"]}))

    incremental_dir = ART / "incremental"
    incremental_dir.mkdir(parents=True, exist_ok=True)
    shutil.rmtree(incremental_dir, ignore_errors=True)
    incremental_dir.mkdir(parents=True, exist_ok=True)
    inc_cmd = [str(TRACER), "-exe", str(FIXTURE),
               "-duration", "0", "-report-interval", "100ms", "-out", str(incremental_dir),
               "--", *fixture_cli_args(30, 100)]
    inc_started = time.monotonic()
    inc_proc = subprocess.Popen(inc_cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    first_report_s: float | None = None
    deadline = time.time() + 10
    while time.time() < deadline:
        summary = incremental_dir / "summary.txt"
        if summary.exists() and summary.stat().st_size > 0:
            first_report_s = time.monotonic() - inc_started
            break
        time.sleep(0.02)
    try:
        inc_rc = inc_proc.wait(timeout=25)
        inc_err = inc_proc.stderr.read() if inc_proc.stderr else ""
    except subprocess.TimeoutExpired:
        inc_proc.kill()
        inc_rc = -1
        inc_err = "incremental run timeout"
    inc_counts = leaf_counts(incremental_dir / "profile.json")
    report["incremental"] = {"first_report_s": first_report_s, "rc": inc_rc,
                            "leaf_counts": inc_counts, "stderr": inc_err[-4000:]}
    checks.append(check("incremental_report_within_10s",
                        first_report_s is not None and first_report_s < 10 and inc_rc == 0
                        and inc_counts.get("clock_nanosleep", 0) == 30,
                        {"first_report_s": first_report_s, "rc": inc_rc, "counts": inc_counts}))

    baseline_walls = [run_fixture_baseline(40, 50)["wall_s"] for _ in range(2)]
    traced_a = run_traced("throughput-a", 40, 50)
    traced_b = run_traced("throughput-b", 40, 50)
    baseline_median = statistics.median(baseline_walls)
    traced_median = statistics.median([traced_a["wall_s"], traced_b["wall_s"]])
    throughput_ratio = baseline_median / traced_median if traced_median > 0 else 0.0
    resource_metrics = traced_b["metrics"]
    report["throughput"] = {
        "baseline_wall_s": baseline_walls, "traced_wall_s": [traced_a["wall_s"], traced_b["wall_s"]],
        "baseline_median_s": baseline_median, "traced_median_s": traced_median,
        "throughput_ratio": throughput_ratio,
    }
    report["resources"] = resource_metrics
    checks.append(check("throughput_at_least_90_percent", throughput_ratio >= 0.90,
                        {"ratio": throughput_ratio, "baseline": baseline_median, "traced": traced_median}))
    checks.append(check("sampler_cpu_at_most_15_percent",
                        float(resource_metrics.get("sampler_cpu_percent", 100)) <= 15.0,
                        resource_metrics))
    checks.append(check("sampler_rss_within_32_mb",
                        float(resource_metrics.get("sampler_rss_mb", 999)) <= 32.0,
                        resource_metrics))

    detach = run_traced("detach", 100, 100, duration="1s", interval="100ms", capture=False)
    detach_metrics = detach["metrics"]
    target_pid = int(detach_metrics.get("target_pid", 0))
    time.sleep(0.3)
    after_rss_kib = rss_kib(target_pid) if target_pid else None
    tracer_pid = None
    state = None
    if target_pid and Path(f"/proc/{target_pid}/status").exists():
        status_text = Path(f"/proc/{target_pid}/status").read_text()
        for line in status_text.splitlines():
            if line.startswith("TracerPid:"):
                tracer_pid = int(line.split()[1])
            if line.startswith("State:"):
                state = line.split()[1]
    before_rss_mb = float(detach_metrics.get("target_rss_mb", 0.0))
    after_rss_mb = (after_rss_kib / 1024.0) if after_rss_kib is not None else None
    rss_delta_mb = abs(after_rss_mb - before_rss_mb) if after_rss_mb is not None else None
    target_alive = after_rss_kib is not None
    report["detach"] = {"metrics": detach_metrics, "target_pid": target_pid,
                         "target_alive": target_alive, "tracer_pid": tracer_pid, "state": state,
                         "rss_before_mb": before_rss_mb, "rss_after_mb": after_rss_mb,
                         "rss_delta_mb": rss_delta_mb}
    if target_pid:
        terminate_pid(target_pid)
    checks.append(check("detach_leaves_target_running", target_alive and tracer_pid == 0 and state != "t",
                        report["detach"]))
    checks.append(check("post_shutdown_rss_delta_within_32_mb",
                        rss_delta_mb is not None and rss_delta_mb <= 32.0, report["detach"]))

    write_report(report, checks)
    passed = all(c["passed"] for c in checks)
    print(f"\nAcceptance {'PASSED' if passed else 'FAILED'}: {sum(c['passed'] for c in checks)}/{len(checks)} gates")
    print(f"Report: {ART / 'acceptance-report.json'}")
    return 0 if passed else 1


def write_report(report: dict, checks: list[dict]) -> None:
    report["checks"] = checks
    report["all_gates_passed"] = all(c["passed"] for c in checks)
    path = ART / "acceptance-report.json"
    path.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    sys.exit(main())
