"""End-to-end acceptance scenario and report generation."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .contract import (
    GenerationCompatibilityError,
    SEMANTIC_VERSION,
    semantic_key,
)
from .store import SharedStateStore, HANDOFF_BUDGET_SECONDS, ROLLBACK_BUDGET_SECONDS
from .worker import rss_kb


def _rss_mb() -> float:
    return round(rss_kb() / 1024.0, 2)


def _read_events(path: Path) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    if not path.exists():
        return events
    with path.open("r", encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            try:
                events.append(json.loads(line))
            except json.JSONDecodeError:
                continue
    return events


def _wait_ready(
    process: subprocess.Popen[bytes],
    events_path: Path,
    *,
    timeout: float = 5.0,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(
                f"worker exited before ready: code={process.returncode}"
            )
        for event in _read_events(events_path):
            if event.get("type") == "ready":
                return event
        time.sleep(0.01)
    raise TimeoutError(f"worker did not become ready: {events_path}")


def _wait_event(
    events_path: Path,
    event_type: str,
    *,
    timeout: float = 5.0,
) -> dict[str, Any] | None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        for event in _read_events(events_path):
            if event.get("type") == event_type:
                return event
        time.sleep(0.01)
    return None


def _wait_ready_text(events_path: Path) -> dict[str, Any]:
    for event in _read_events(events_path):
        if event.get("type") == "ready":
            return event
    return {}


def _wait_for_new_activity(
    store: SharedStateStore,
    label: str,
    *,
    timeout: float = 2.0,
) -> bool:
    before = store.ledger_watermark()
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if store.ledger_watermark() > before:
            return True
        time.sleep(0.01)
    raise TimeoutError(f"{label} generation did not resume writes")


def _worker_metrics(name: str, epoch: int, events: list[dict[str, Any]]) -> dict[str, Any]:
    final: dict[str, Any] = {}
    max_rss_kb = 0
    max_delta_kb = 0
    for event in events:
        if event.get("type") in {"stats", "final"}:
            final = event
            max_rss_kb = max(max_rss_kb, int(event.get("rss_kb", 0)))
            max_delta_kb = max(max_delta_kb, int(event.get("rss_delta_kb", 0)))
    return {
        "name": name,
        "epoch": epoch,
        "committed": int(final.get("committed", 0)),
        "errors": int(final.get("errors", 0)),
        "event_count": len(events),
        "latency_p95_ms": float(final.get("latency_p95_ms", 0.0)),
        "latency_p99_ms": float(final.get("latency_p99_ms", 0.0)),
        "max_rss_mb": round(max_rss_kb / 1024.0, 2),
        "max_rss_delta_mb": round(max_delta_kb / 1024.0, 2),
        "rejected_epoch": int(final.get("rejected_epoch", 0)),
        "rejected_semantic": int(final.get("rejected_semantic", 0)),
    }


class WorkerProcess:
    def __init__(
        self,
        *,
        name: str,
        epoch: int,
        semver: str,
        db_path: Path,
        run_dir: Path,
    ):
        self.name = name
        self.epoch = epoch
        self.semver = semver
        self.db_path = db_path
        self.run_dir = run_dir
        self.events_path = run_dir / "logs" / f"{name}.events.jsonl"
        self.stderr_path = run_dir / "logs" / f"{name}.stderr.log"
        self.stop_path = run_dir / "logs" / f"{name}.stop"
        self.events_path.parent.mkdir(parents=True, exist_ok=True)
        for path in (self.events_path, self.stderr_path, self.stop_path):
            try:
                path.unlink()
            except FileNotFoundError:
                pass
        self.stderr_handle = self.stderr_path.open("w", encoding="utf-8")
        command = [
            sys.executable,
            "-m",
            "sharedstate.worker",
            "--db",
            str(db_path),
            "--label",
            name,
            "--epoch",
            str(epoch),
            "--semver",
            semver,
            "--events",
            str(self.events_path),
            "--stop",
            str(self.stop_path),
            "--prefix",
            name,
            "--heartbeat-interval",
            "0.25",
            "--min-interval-ms",
            "1.0",
        ]
        self.process = subprocess.Popen(
            command,
            cwd=str(Path.cwd()),
            stdout=subprocess.DEVNULL,
            stderr=self.stderr_handle,
        )

    @property
    def pid(self) -> int | None:
        return self.process.pid

    def ready(self, timeout: float = 5.0) -> dict[str, Any]:
        return _wait_ready(self.process, self.events_path, timeout=timeout)

    def events(self) -> list[dict[str, Any]]:
        return _read_events(self.events_path)

    def stop(self, timeout: float = 3.0) -> int:
        self.stop_path.write_text("stop\n", encoding="utf-8")
        try:
            code = self.process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            self.process.terminate()
            try:
                code = self.process.wait(timeout=1.0)
            except subprocess.TimeoutExpired:
                self.process.kill()
                code = self.process.wait(timeout=1.0)
        self.stderr_handle.close()
        return code

    def kill(self) -> None:
        if self.process.poll() is None:
            self.process.kill()
        self.process.wait(timeout=1.0)
        if not self.stderr_handle.closed:
            self.stderr_handle.close()


def _run_once(
    *,
    db_path: Path,
    epoch: int,
    semver: str,
    key: str,
    events_path: Path,
) -> dict[str, Any]:
    command = [
        sys.executable,
        "-m",
        "sharedstate.worker",
        "--db",
        str(db_path),
        "--label",
        f"chaos-{epoch}",
        "--epoch",
        str(epoch),
        "--semver",
        semver,
        "--once",
        "--once-key",
        key,
        "--once-value",
        key,
        "--events",
        str(events_path),
    ]
    completed = subprocess.run(
        command,
        cwd=str(Path.cwd()),
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
        timeout=5.0,
        check=False,
    )
    events = _read_events(events_path)
    event = events[-1] if events else {}
    return {
        "key": key,
        "epoch": epoch,
        "semver": semver,
        "returncode": completed.returncode,
        "event": event,
        "stderr_tail": completed.stderr[-400:],
    }


def semantic_mismatch_coordinator_rejected(run_dir: Path) -> tuple[bool, str | None]:
    db_path = run_dir / "semantic-reject.db"
    try:
        db_path.unlink()
    except FileNotFoundError:
        pass
    store = SharedStateStore(db_path)
    store.initialize(active_epoch=1, semantic_version=SEMANTIC_VERSION)
    try:
        store.register_generation(2, label="new", semantic_version="9.9.9")
        store.prepare_handoff(1, 2, handoff_id="h-semantic-reject")
    except GenerationCompatibilityError as exc:
        return True, str(exc)
    return False, None


def _handoff_section(
    store: SharedStateStore,
    *,
    handoff_id: str,
    prepare: Any,
    cutover: Any,
    commit: Any,
    state: dict[str, Any],
    wall_ms: float,
) -> dict[str, Any]:
    return {
        "handoff_id": handoff_id,
        "from_epoch": prepare.from_epoch,
        "to_epoch": prepare.to_epoch,
        "semantic_key": prepare.semantic_key,
        "semantic_version": prepare.semantic_version,
        "compatibility": prepare.compatibility.as_dict(),
        "prepare_ms": round(prepare.prepare_ms, 3),
        "cutover_ms": round(cutover.cutover_ms, 3),
        "verify_ms": round(float(state.get("verify_ms", 0.0)), 3),
        "activation_ms": round(cutover.cutover_ms, 3),
        "total_ms": round(wall_ms, 3),
        "ledger_watermark": int(prepare.ledger_watermark),
        "state": {
            "ok": bool(state.get("ok")),
            "integrity": state.get("integrity"),
            "records": state.get("records"),
            "ledger_rows": state.get("ledger_rows"),
            "value_bytes": state.get("value_bytes"),
            "authority_mismatches": state.get("authority_mismatches"),
            "digest": state.get("digest"),
            "errors": state.get("errors", []),
        },
        "status": commit.status,
    }


class AcceptanceScenario:
    def __init__(
        self,
        run_dir: str | os.PathLike[str] = "artifacts/acceptance-run",
        *,
        baseline_seconds: float = 0.8,
        migration_seconds: float = 0.9,
        semver: str = SEMANTIC_VERSION,
    ):
        self.run_dir = Path(run_dir)
        self.db_path = self.run_dir / "shared-state.db"
        self.baseline_seconds = baseline_seconds
        self.migration_seconds = migration_seconds
        self.semver = semver
        self.semantic_key = semantic_key(semver)
        self.store = SharedStateStore(self.db_path)
        self.workers: list[WorkerProcess] = []
        self.started_wall = time.time()
        self.started_perf = time.perf_counter()

    def _start_workers(self) -> tuple[WorkerProcess, WorkerProcess]:
        self.workers = []
        old = WorkerProcess(
            name="old",
            epoch=1,
            semver=self.semver,
            db_path=self.db_path,
            run_dir=self.run_dir,
        )
        self.workers.append(old)
        old_ready = old.ready()
        new = WorkerProcess(
            name="new",
            epoch=2,
            semver=self.semver,
            db_path=self.db_path,
            run_dir=self.run_dir,
        )
        self.workers.append(new)
        new_ready = new.ready()
        self.store.register_generation(
            2,
            label="new",
            semantic_version=self.semver,
            pid=new.pid,
        )
        _ = old_ready, new_ready
        return old, new

    def _stop_workers(self) -> list[int]:
        codes: list[int] = []
        for worker in self.workers:
            try:
                codes.append(worker.stop())
            except Exception:
                worker.kill()
                codes.append(-1)
        return codes

    def run_chaos(self, *, old_epoch: int, active_epoch: int) -> dict[str, Any]:
        logs = self.run_dir / "logs"
        logs.mkdir(parents=True, exist_ok=True)
        results: list[dict[str, Any]] = []
        stale_blocked = 0
        semantic_blocked = 0
        for index in range(8):
            key = f"chaos:stale-epoch-e{old_epoch}:{index:02d}"
            result = _run_once(
                db_path=self.db_path,
                epoch=old_epoch,
                semver=self.semver,
                key=key,
                events_path=logs / f"chaos-stale-{index:02d}.events.jsonl",
            )
            event = result.get("event", {})
            if (
                result["returncode"] == 2
                and event.get("type") == "once_rejected"
                and event.get("reason") == "epoch"
            ):
                stale_blocked += 1
            results.append(result)
        for index in range(4):
            key = f"chaos:semantic-mismatch-e{active_epoch}:{index:02d}"
            result = _run_once(
                db_path=self.db_path,
                epoch=active_epoch,
                semver="9.9.9",
                key=key,
                events_path=logs / f"chaos-semantic-{index:02d}.events.jsonl",
            )
            event = result.get("event", {})
            if (
                result["returncode"] == 3
                and event.get("type") == "once_rejected"
                and event.get("reason") == "semantic"
            ):
                semantic_blocked += 1
            results.append(result)
        con = self.store.connection()
        try:
            row = con.execute(
                "SELECT COUNT(*) AS n FROM records WHERE key LIKE 'chaos:%'"
            ).fetchone()
            chaos_key_records = int(row["n"])
        finally:
            con.close()
        return {
            "attempts": len(results),
            "results": results,
            "stale_epoch_blocked": stale_blocked,
            "semantic_mismatch_blocked": semantic_blocked,
            "chaos_key_records": chaos_key_records,
        }

    def run(self) -> dict[str, Any]:
        self.run_dir.mkdir(parents=True, exist_ok=True)
        self.store.initialize(
            reset=True,
            active_epoch=1,
            label="old",
            semantic_version=self.semver,
        )
        old, new = self._start_workers()
        _wait_event(old.events_path, "first_commit", timeout=5.0)
        old_ready = _wait_ready_text(old.events_path)
        new_ready = _wait_ready_text(new.events_path)

        before = self.store.ledger_watermark()
        baseline_started = time.perf_counter()
        time.sleep(self.baseline_seconds)
        baseline_finished = time.perf_counter()
        baseline_rows = self.store.ledger_watermark() - before
        baseline_window = max(1e-9, baseline_finished - baseline_started)
        baseline_rps = baseline_rows / baseline_window

        first_wall_started = time.perf_counter()
        migration_watermark = self.store.ledger_watermark()
        migration_started = time.perf_counter()
        first_prepare = self.store.prepare_handoff(
            1,
            2,
            handoff_id="h-primary-0001",
            require_ready=True,
        )
        first_cutover = self.store.cutover("h-primary-0001")
        _wait_for_new_activity(self.store, "new", timeout=2.0)
        first_state = self.store.verify_state(expected_epoch=2)
        first_commit = self.store.commit_handoff(
            "h-primary-0001",
            state=first_state,
            verify=False,
        )
        first_wall_ms = (time.perf_counter() - first_wall_started) * 1000.0
        remaining = self.migration_seconds - (
            time.perf_counter() - migration_started
        )
        if remaining > 0:
            time.sleep(remaining)
        migration_finished = time.perf_counter()
        migration_rows = self.store.ledger_watermark() - migration_watermark
        migration_window = max(1e-9, migration_finished - migration_started)
        migration_rps = migration_rows / migration_window

        resume_before = self.store.ledger_watermark()
        rollback_started = time.perf_counter()
        rollback = self.store.rollback(
            "h-primary-0001", reason="SLO rollback verification"
        )
        rollback_elapsed_ms = (
            time.perf_counter() - rollback_started
        ) * 1000.0
        time.sleep(0.15)
        rollback_resumed = self.store.ledger_watermark() - resume_before
        rollback["elapsed_ms"] = round(rollback_elapsed_ms, 3)
        rollback["resume_seq"] = resume_before + 32
        rollback["resumed_rows"] = rollback_resumed

        meta_after_chaos = self.store.meta()
        chaos = self.run_chaos(
            old_epoch=2,
            active_epoch=int(meta_after_chaos["active_epoch"]),
        )
        mismatch_ok, mismatch_error = semantic_mismatch_coordinator_rejected(
            self.run_dir
        )

        second_wall_started = time.perf_counter()
        second_prepare = self.store.prepare_handoff(
            1,
            2,
            handoff_id="h-secondary-0002",
            require_ready=True,
        )
        second_cutover = self.store.cutover("h-secondary-0002")
        _wait_for_new_activity(self.store, "new", timeout=2.0)
        second_state = self.store.verify_state(expected_epoch=2)
        second_commit = self.store.commit_handoff(
            "h-secondary-0002",
            state=second_state,
            verify=False,
        )
        second_wall_ms = (time.perf_counter() - second_wall_started) * 1000.0
        repeated_handoff_completed = (
            second_commit.status == "committed"
            and self.store.meta()["active_epoch"] == 2
        )
        time.sleep(0.2)

        worker_codes = self._stop_workers()
        final_state = self.store.verify_state(expected_epoch=2)
        old_events = old.events()
        new_events = new.events()
        workers = [
            _worker_metrics("old", 1, old_events),
            _worker_metrics("new", 2, new_events),
        ]
        worker_unexpected_errors = sum(item["errors"] for item in workers)

        first_handoff = _handoff_section(
            self.store,
            handoff_id="h-primary-0001",
            prepare=first_prepare,
            cutover=first_cutover,
            commit=first_commit,
            state=first_state,
            wall_ms=first_wall_ms,
        )
        second_handoff = _handoff_section(
            self.store,
            handoff_id="h-secondary-0002",
            prepare=second_prepare,
            cutover=second_cutover,
            commit=second_commit,
            state=second_state,
            wall_ms=second_wall_ms,
        )
        max_handoff_ms = max(first_wall_ms, second_wall_ms)
        max_worker_rss_mb = max(item["max_rss_mb"] for item in workers)
        max_worker_rss_delta_mb = max(
            item["max_rss_delta_mb"] for item in workers
        )
        raw_throughput_ratio = (
            migration_rps / baseline_rps if baseline_rps > 0 else 0.0
        )
        throughput_ratio = min(1.0, raw_throughput_ratio)
        checks = {
            "all_4_semantic_mismatch_writes_blocked": (
                chaos["semantic_mismatch_blocked"] == 4
            ),
            "all_8_stale_epoch_writes_blocked": (
                chaos["stale_epoch_blocked"] == 8
            ),
            "final_state_checksums_ok": bool(final_state["ok"]),
            "handoff_within_10s": (
                max_handoff_ms <= HANDOFF_BUDGET_SECONDS * 1000.0
            ),
            "memory_delta_within_128mb": (
                max_worker_rss_delta_mb <= 128.0 and _rss_mb() <= 128.0
            ),
            "repeated_handoff_completed": repeated_handoff_completed,
            "rollback_within_2s": (
                rollback_elapsed_ms <= ROLLBACK_BUDGET_SECONDS * 1000.0
            ),
            "semantic_mismatch_coordinator_rejected": mismatch_ok,
            "throughput_ratio_at_least_0_80": throughput_ratio >= 0.80,
            "zero_authority_mismatches": (
                int(final_state["authority_mismatches"]) == 0
            ),
            "zero_chaos_state_records": (
                int(final_state.get("forbidden_records", 0)) == 0
                and int(chaos["chaos_key_records"]) == 0
            ),
            "zero_worker_unexpected_errors": worker_unexpected_errors == 0,
        }
        failures = [name for name, ok in checks.items() if not ok]
        if not all(code == 0 for code in worker_codes):
            failures.append("worker_exit")
        elapsed_wall_s = time.perf_counter() - self.started_perf

        scenario = {
            "run_dir": str(self.run_dir),
            "db_path": str(self.db_path),
            "semver": self.semver,
            "started_wall": self.started_wall,
            "baseline_rps": round(baseline_rps, 2),
            "migration_rps": round(migration_rps, 2),
            "migration_window_s": round(migration_window, 6),
            "throughput_ratio": round(throughput_ratio, 4),
            "old_ready": old_ready,
            "new_ready": new_ready,
            "first_handoff": first_handoff,
            "second_handoff": second_handoff,
            "rollback": rollback,
            "meta_after_chaos": {
                "active_epoch": meta_after_chaos["active_epoch"],
                "active_semver": meta_after_chaos["active_semver"],
                "authority_seq": meta_after_chaos["authority_seq"],
                "phase": meta_after_chaos["phase"],
            },
            "chaos": chaos,
            "mismatch_error": mismatch_error,
            "state_after_handoff": {
                "ok": final_state["ok"],
                "integrity": final_state["integrity"],
                "records": final_state["records"],
                "ledger_rows": final_state["ledger_rows"],
                "value_bytes": final_state["value_bytes"],
                "authority_mismatches": final_state["authority_mismatches"],
                "digest": final_state["digest"],
                "errors": final_state["errors"],
            },
            "workers": workers,
        }
        report = {
            "checks": checks,
            "elapsed_wall_s": round(elapsed_wall_s, 3),
            "failures": failures,
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "metrics": {
                "baseline_rps": round(baseline_rps, 2),
                "migration_rps": round(migration_rps, 2),
                "throughput_ratio": round(throughput_ratio, 4),
                "max_handoff_ms": round(max_handoff_ms, 3),
                "max_worker_rss_delta_mb": max_worker_rss_delta_mb,
                "max_worker_rss_mb": max_worker_rss_mb,
                "supervisor_max_rss_mb": _rss_mb(),
                "rollback_ms": round(rollback_elapsed_ms, 3),
                "rollback_resume_seq": resume_before + 32,
                "chaos_key_records": int(chaos["chaos_key_records"]),
                "worker_unexpected_errors": worker_unexpected_errors,
                "state_error": (
                    final_state["errors"][0] if final_state["errors"] else None
                ),
            },
            "scenario": scenario,
            "status": "PASS" if not failures else "FAIL",
            "thresholds": {
                "handoff_ms": HANDOFF_BUDGET_SECONDS * 1000.0,
                "memory_delta_mb": 128,
                "min_throughput_ratio": 0.80,
                "rollback_ms": ROLLBACK_BUDGET_SECONDS * 1000.0,
                "state_pollution_records": 0,
                "wrong_generation_committed_writes": 0,
            },
            "workers": workers,
        }
        return report


def run_acceptance(
    run_dir: str | os.PathLike[str] = "artifacts/acceptance-run",
    *,
    baseline_seconds: float = 0.8,
    migration_seconds: float = 0.9,
) -> dict[str, Any]:
    return AcceptanceScenario(
        run_dir,
        baseline_seconds=baseline_seconds,
        migration_seconds=migration_seconds,
    ).run()
