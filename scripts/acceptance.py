#!/usr/bin/env python3
"""Local acceptance harness for the version-consistent snapstore.

The workload mirrors the quantitative contract from the task:
500 scanned keys plus one hot key, continuous writes, snapshot scans and
compaction running together. It writes a JSON report under artifacts/.
"""

from __future__ import annotations

import argparse
import http.client
import json
import math
import os
import random
import shutil
import socket
import subprocess
import sys
import threading
import time
import urllib.parse
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ARTIFACTS = ROOT / "artifacts"
ARTIFACTS.mkdir(parents=True, exist_ok=True)


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def percentile(values: list[float], ratio: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, math.ceil(ratio * len(ordered)) - 1))
    return ordered[index]


def rss_bytes(pid: int) -> int:
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) * 1024
    except OSError:
        pass
    return 0


class Client:
    def __init__(self, host: str, port: int):
        self.host = host
        self.port = port
        self.local = threading.local()

    def connection(self) -> http.client.HTTPConnection:
        connection = getattr(self.local, "connection", None)
        if connection is None:
            connection = http.client.HTTPConnection(self.host, self.port, timeout=10)
            self.local.connection = connection
        return connection

    def request(self, method: str, path: str, body: bytes | None = None,
                headers: dict[str, str] | None = None) -> tuple[int, dict[str, str], bytes]:
        last_error: Exception | None = None
        for attempt in range(2):
            connection = self.connection()
            try:
                connection.request(method, path, body=body, headers=headers or {})
                response = connection.getresponse()
                payload = response.read()
                return response.status, dict(response.getheaders()), payload
            except (http.client.HTTPException, OSError) as exc:
                last_error = exc
                try:
                    connection.close()
                except OSError:
                    pass
                self.local.connection = http.client.HTTPConnection(self.host, self.port, timeout=10)
        raise RuntimeError(f"HTTP {method} {path} failed: {last_error}")

    def json(self, method: str, path: str, value: object | None = None):
        body = None if value is None else json.dumps(value).encode()
        headers = {"Content-Type": "application/json"} if body is not None else {}
        status, response_headers, payload = self.request(method, path, body, headers)
        try:
            decoded = json.loads(payload) if payload else {}
        except json.JSONDecodeError as exc:
            raise RuntimeError(f"invalid JSON from {path}: {payload[:200]!r}") from exc
        return status, response_headers, decoded, payload

    def put_value(self, key: str, value: str) -> int:
        path = "/v1/key/" + urllib.parse.quote(key, safe="")
        status, _, _ = self.request(
            "PUT", path, value.encode(), {"Content-Type": "application/octet-stream"}
        )
        return status


class ServerHandle:
    def __init__(self, port: int, binary: Path, log_path: Path):
        self.port = port
        self.binary = binary
        self.log_path = log_path
        self.log_file = log_path.open("wb")
        self.process: subprocess.Popen[bytes] | None = None

    def start(self) -> None:
        environment = os.environ.copy()
        environment.setdefault("GOTMPDIR", str(ROOT / ".tmp"))
        Path(environment["GOTMPDIR"]).mkdir(parents=True, exist_ok=True)
        self.process = subprocess.Popen(
            [
                str(self.binary),
                "-addr", f"127.0.0.1:{self.port}",
                "-snapshot-ttl", "30s",
                "-memory", "134217728",
                "-shards", "64",
            ],
            cwd=ROOT,
            stdout=self.log_file,
            stderr=subprocess.STDOUT,
            env=environment,
        )
        client = Client("127.0.0.1", self.port)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                raise RuntimeError(f"server exited early with code {self.process.returncode}; see {self.log_path}")
            try:
                status, _, _, payload = client.json("GET", "/v1/health")
                if status == 200 and json.loads(payload or b"{}").get("status") == "ok":
                    return
            except (RuntimeError, OSError, json.JSONDecodeError):
                time.sleep(0.05)
        raise RuntimeError(f"server did not become healthy; see {self.log_path}")

    def stop(self) -> None:
        if self.process is not None and self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=5)
        self.log_file.close()


class Counter:
    def __init__(self) -> None:
        self.value = 0
        self.lock = threading.Lock()

    def add(self, amount: int = 1) -> None:
        with self.lock:
            self.value += amount


def build_binary(no_build: bool) -> Path:
    binary = ROOT / ".tmp" / "snapstore-acceptance"
    if no_build and binary.exists():
        return binary
    go = shutil.which("go")
    if go is None:
        raise RuntimeError("go toolchain is required to build snapstore")
    binary.parent.mkdir(parents=True, exist_ok=True)
    environment = os.environ.copy()
    environment["GOTMPDIR"] = str(ROOT / ".tmp")
    Path(environment["GOTMPDIR"]).mkdir(parents=True, exist_ok=True)
    completed = subprocess.run(
        [go, "build", "-o", str(binary), "./cmd/snapstore"],
        cwd=ROOT,
        env=environment,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        timeout=180,
    )
    if completed.returncode != 0:
        raise RuntimeError(f"go build failed:\n{completed.stdout}")
    return binary


def run_writers_until(client: Client, keys: list[str], writer_count: int,
                     deadline: float, errors: list[str]) -> tuple[int, float]:
    operations = Counter()
    started = time.monotonic()
    threads: list[threading.Thread] = []

    def writer(writer_id: int) -> None:
        iteration = 0
        while time.monotonic() < deadline:
            key = keys[(iteration * writer_count + writer_id) % len(keys)]
            value = f"w{writer_id}-{iteration:06d}-{time.time_ns() % 1_000_000}"
            try:
                status = client.put_value(key, value)
                if status != 200:
                    errors.append(f"writer {writer_id} PUT {key} status {status}")
                else:
                    operations.add()
            except Exception as exc:  # noqa: BLE001 - report and fail the gate
                errors.append(f"writer {writer_id} PUT {key}: {exc!r}")
            iteration += 1

    for writer_id in range(writer_count):
        thread = threading.Thread(target=writer, args=(writer_id,), daemon=True)
        thread.start()
        threads.append(thread)
    for thread in threads:
        thread.join()
    return operations.value, time.monotonic() - started


def run_acceptance(args: argparse.Namespace) -> tuple[dict, bool]:
    if args.quick:
        baseline_seconds = 1.0
        protected_seconds = 2.0
        reader_count = 1
        scan_interval = 0.25
        compact_interval = 0.05
    else:
        baseline_seconds = 3.0
        protected_seconds = 6.0
        reader_count = 1
        scan_interval = 0.50
        compact_interval = 0.10

    scan_key_count = 500
    keys = [f"key-{index:04d}" for index in range(scan_key_count)] + ["hot"]
    binary = build_binary(args.no_build)
    port = free_port()
    log_path = ARTIFACTS / "snapshot-acceptance-server.log"
    server = ServerHandle(port, binary, log_path)
    server.start()
    assert server.process is not None
    pid = server.process.pid
    client = Client("127.0.0.1", port)
    errors: list[str] = []

    try:
        for index, key in enumerate(keys):
            status = client.put_value(key, f"seed-{index:04d}")
            if status != 200:
                errors.append(f"seed PUT {key} status {status}")
        if errors:
            raise RuntimeError("seed workload failed: " + "; ".join(errors[:5]))

        baseline_deadline = time.monotonic() + baseline_seconds
        baseline_ops, baseline_elapsed = run_writers_until(
            client, keys, args.writers, baseline_deadline, errors
        )
        baseline_rps = baseline_ops / max(baseline_elapsed, 1e-9)
        rss_before = rss_bytes(pid)

        status, _, snapshot_info, raw = client.json(
            "POST", "/v1/snapshots?ttl=60s"
        )
        if status != 201:
            raise RuntimeError(f"create snapshot status {status}: {raw!r}")
        snapshot_id = snapshot_info["id"]
        ttl_cap = float(snapshot_info.get("ttl_seconds", 0.0))

        status, _, initial_scan, raw = client.json(
            "GET", f"/v1/snapshots/{snapshot_id}/scan?limit=1000"
        )
        if status != 200:
            raise RuntimeError(f"initial snapshot scan status {status}: {raw!r}")
        expected = {
            record["key"]: (record["sequence"], record["value_base64"])
            for record in initial_scan.get("records", [])
        }

        deadline = time.monotonic() + protected_seconds
        latencies: list[float] = []
        latency_lock = threading.Lock()
        validation_scans = 1
        validation_records = len(initial_scan.get("records", []))
        duplicate_results = 0
        count_mismatches = 0
        version_mismatches = 0
        validation_errors = 0
        compactions = Counter()

        def reader(reader_id: int) -> None:
            rng = random.Random(4000 + reader_id)
            while time.monotonic() < deadline:
                key = rng.choice(keys)
                started = time.perf_counter()
                try:
                    response_status, _, _ = client.request(
                        "GET",
                        f"/v1/snapshots/{snapshot_id}/key/" + urllib.parse.quote(key, safe=""),
                    )
                    elapsed_ms = (time.perf_counter() - started) * 1000.0
                    with latency_lock:
                        latencies.append(elapsed_ms)
                    if response_status != 200:
                        errors.append(f"reader {reader_id} GET {key} status {response_status}")
                except Exception as exc:  # noqa: BLE001
                    errors.append(f"reader {reader_id} GET {key}: {exc!r}")

        def validator() -> None:
            nonlocal validation_scans, validation_records
            nonlocal duplicate_results, count_mismatches, version_mismatches, validation_errors
            while time.monotonic() < deadline:
                try:
                    scan_status, _, scan, _ = client.json(
                        "GET", f"/v1/snapshots/{snapshot_id}/scan?limit=1000"
                    )
                    if scan_status != 200:
                        validation_errors += 1
                        errors.append(f"validation scan status {scan_status}")
                    else:
                        records = scan.get("records", [])
                        validation_scans += 1
                        validation_records += len(records)
                        record_keys = [record["key"] for record in records]
                        duplicate_results += len(record_keys) - len(set(record_keys))
                        if len(records) != len(keys):
                            count_mismatches += 1
                        actual = {
                            record["key"]: (record["sequence"], record["value_base64"])
                            for record in records
                        }
                        if set(actual) != set(expected):
                            count_mismatches += 1
                        for key, expected_value in expected.items():
                            if actual.get(key) != expected_value:
                                version_mismatches += 1
                except Exception as exc:  # noqa: BLE001
                    validation_errors += 1
                    errors.append(f"validator: {exc!r}")
                time.sleep(scan_interval)

        def compactor() -> None:
            while time.monotonic() < deadline:
                try:
                    compact_status, _, stats, _ = client.json("POST", "/v1/compact")
                    if compact_status != 200:
                        errors.append(f"compaction status {compact_status}")
                    else:
                        compactions.add(1)
                except Exception as exc:  # noqa: BLE001
                    errors.append(f"compactor: {exc!r}")
                time.sleep(compact_interval)

        background: list[threading.Thread] = []
        for reader_id in range(reader_count):
            thread = threading.Thread(target=reader, args=(reader_id,), daemon=True)
            thread.start()
            background.append(thread)
        validator_thread = threading.Thread(target=validator, daemon=True)
        validator_thread.start()
        background.append(validator_thread)
        compactor_thread = threading.Thread(target=compactor, daemon=True)
        compactor_thread.start()
        background.append(compactor_thread)

        protected_ops, protected_elapsed = run_writers_until(
            client, keys, args.writers, deadline, errors
        )
        protected_rps = protected_ops / max(protected_elapsed, 1e-9)
        for thread in background:
            thread.join(timeout=max(2.0, protected_seconds + 2.0))

        rss_after = rss_bytes(pid)
        try:
            client.json("POST", f"/v1/snapshots/{snapshot_id}/close")
            client.json("POST", "/v1/compact")
        except Exception as exc:  # noqa: BLE001
            errors.append(f"cleanup: {exc!r}")

        p99 = percentile(latencies, 0.99)
        memory_delta = rss_after - rss_before
        write_ratio = protected_rps / baseline_rps if baseline_rps > 0 else 0.0
        gates = {
            "zero_duplicate_results": duplicate_results == 0,
            "zero_version_or_count_mismatch": count_mismatches == 0 and version_mismatches == 0,
            "read_p99_at_most_80ms": p99 <= 80.0,
            "write_throughput_at_least_70_percent": write_ratio >= 0.70,
            "memory_growth_at_most_128MiB": memory_delta <= 134_217_728,
            "snapshot_ttl_capped_at_30s": abs(ttl_cap - 30.0) < 1e-6,
            "no_workload_errors": not errors and validation_errors == 0,
            "both_write_phases_completed": baseline_ops > 0 and protected_ops > 0,
        }
        report = {
            "uid": "4-0086",
            "generated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
            "mode": args.mode,
            "passed": all(gates.values()),
            "gates": gates,
            "thresholds": {
                "p99_seconds": 0.08,
                "write_ratio_min": 0.70,
                "memory_growth_bytes_max": 134_217_728,
                "snapshot_ttl_max_seconds": 30,
            },
            "metrics": {
                "scan_keys": scan_key_count,
                "reader_samples": len(latencies),
                "p50_ms": percentile(latencies, 0.50),
                "p95_ms": percentile(latencies, 0.95),
                "p99_ms": p99,
                "max_ms": max(latencies, default=0.0),
                "baseline_write_ops": baseline_ops,
                "baseline_write_ops_per_second": baseline_rps,
                "protected_write_ops": protected_ops,
                "protected_write_ops_per_second": protected_rps,
                "write_throughput_ratio": write_ratio,
                "rss_before_phase_bytes": rss_before,
                "rss_after_phase_bytes": rss_after,
                "memory_delta_bytes": memory_delta,
                "memory_delta_mib": memory_delta / 1_048_576.0,
                "validation_scans": validation_scans,
                "validation_records": validation_records,
                "validation_duplicates": duplicate_results,
                "validation_count_mismatches": count_mismatches,
                "validation_version_mismatches": version_mismatches,
                "validation_errors": validation_errors,
                "workload_errors": errors[:50],
                "ttl_cap_seconds": ttl_cap,
                "compaction_calls": compactions.value,
                "writer_threads": args.writers,
                "reader_threads": reader_count,
            },
            "server": {"base_url": f"http://127.0.0.1:{port}", "pid": pid},
            "log": str(log_path),
        }
        return report, report["passed"]
    finally:
        server.stop()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run snapstore snapshot acceptance")
    parser.add_argument("--quick", action="store_true", help="short local gate workload")
    parser.add_argument("--mode", choices=["quick", "full"], default=None)
    parser.add_argument("--no-build", action="store_true", help="reuse .tmp/snapstore-acceptance")
    parser.add_argument("--writers", type=int, default=8, help="concurrent writer threads")
    args = parser.parse_args(argv)
    if args.mode == "quick":
        args.quick = True
    elif args.mode == "full":
        args.quick = False
    args.mode = "quick" if args.quick else "full"

    report, passed = run_acceptance(args)
    report_path = ARTIFACTS / (
        "snapshot-acceptance-quick.json" if args.quick else "snapshot-acceptance.json"
    )
    report_path.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    metrics = report["metrics"]
    print(f"acceptance report: {report_path}")
    print(
        f"passed={report['passed']} p99={metrics['p99_ms']:.3f}ms "
        f"write_ratio={metrics['write_throughput_ratio']:.3f} "
        f"memory_delta={metrics['memory_delta_mib']:.2f}MiB"
    )
    for gate_name, gate_passed in report["gates"].items():
        print(f"  [{'PASS' if gate_passed else 'FAIL'}] {gate_name}")
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
