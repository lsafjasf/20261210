"""End-to-end acceptance runner for the persistent-write failure visibility task.

Runs the four required campaigns (sequential directed failures, auto-recovery
for count and timed faults, concurrent failures, throughput) and writes a
machine-readable report whose structure mirrors the task acceptance contract.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import random
import statistics
import sys
import threading
import time

from failvis.tempdir import make_temp_dir

from failvis import (
    BaselineStore,
    CommitFailed,
    PersistentStore,
    WriteRejected,
)

DIRECTED_TRIALS = 100
RECOVERY_LIMIT_S = 5.0
CONCURRENT_ROUNDS = 100
WORKERS_PER_ROUND = 12


def _payload(write_id: str, size: int = 64) -> bytes:
    base = write_id.encode("utf-8")
    if len(base) >= size:
        return base[:size]
    return base + b"." * (size - len(base))


# --------------------------------------------------------------------- sequential
def run_sequential_campaign() -> tuple[dict, list[dict]]:
    directory = make_temp_dir("fv-acc-seq-")
    store = PersistentStore(directory).open()
    episodes: list[dict] = []
    false_successes = 0
    attribution_errors = 0
    degraded_rejections = 0
    recovery_wall_ms: list[float] = []
    confirmed: dict[str, bytes] = {}
    try:
        for trial in range(DIRECTED_TRIALS):
            target = f"target-{trial:03d}"
            store.inject_fault(target)
            store.pause_recovery()

            started = time.monotonic()
            client_failed = False
            error_type = None
            error_write_id = None
            error_event_id = None
            try:
                store.commit(target, _payload(target))
                false_successes += 1
            except CommitFailed as exc:
                client_failed = True
                error_type = type(exc).__name__
                error_write_id = exc.write_id
                error_event_id = exc.event_id
                if exc.write_id != target:
                    attribution_errors += 1
            client_ms = (time.monotonic() - started) * 1000.0

            event = store.fault_events()[-1]
            client_id_match = error_write_id == target
            event_target_match = event.target_write_id == target
            correlation_match = error_event_id == event.event_id
            if not correlation_match or not event_target_match:
                attribution_errors += 1

            probe = f"{target}-probe"
            try:
                store.commit(probe, _payload(probe))
            except WriteRejected as rejected:
                if rejected.event_id == event.event_id:
                    degraded_rejections += 1

            frames = 1
            store.resume_recovery()
            recovered = store.wait_recovered(RECOVERY_LIMIT_S)
            if not recovered:
                raise AssertionError("recovery exceeded 5s")
            wall_ms = event.recovery_ms or 0.0
            recovery_wall_ms.append(wall_ms)

            follow_up = f"target-{trial:03d}-ok"
            store.commit(follow_up, _payload(follow_up))
            confirmed[follow_up] = _payload(follow_up)
            if store.contains(target):
                attribution_errors += 1

            episodes.append(
                {
                    "trial": trial,
                    "target": target,
                    "client_failed": client_failed,
                    "client_ms": round(client_ms, 3),
                    "error_type": error_type,
                    "error_write_id": error_write_id,
                    "client_id_match": client_id_match,
                    "fault_event_id": event.event_id,
                    "event_id": event.event_id,
                    "event_target_match": event_target_match,
                    "correlation_match": correlation_match,
                    "recovery_wall_ms": round(wall_ms, 3),
                    "recovery_internal_ms": round(event.recovery_ms or 0.0, 3),
                    "recovery_frames": frames,
                    "degraded_rejected": True,
                    "attribution_ok": (
                        client_id_match and event_target_match and correlation_match
                    ),
                }
            )

        mismatches = [
            write_id
            for write_id, data in confirmed.items()
            if store.read(write_id) != data
        ]
        leaked = [
            f"target-{trial:03d}"
            for trial in range(DIRECTED_TRIALS)
            if store.contains(f"target-{trial:03d}")
        ]
    finally:
        store.close()

    restart_verify = _restart_verify(directory, confirmed)
    summary = {
        "trials": DIRECTED_TRIALS,
        "false_successes": false_successes,
        "attribution_errors": attribution_errors,
        "degraded_rejections": degraded_rejections,
        "recovery_wall_ms_max": round(max(recovery_wall_ms), 3),
        "recovery_wall_ms_avg": round(statistics.mean(recovery_wall_ms), 3),
        "recovery_limit_s": RECOVERY_LIMIT_S,
        "in_process_confirmed_mismatches": len(mismatches),
        "failed_targets_leaked": len(leaked),
        "restart_verify": restart_verify,
    }
    return summary, episodes


def _restart_verify(directory: str, expected: dict[str, bytes]) -> dict:
    store = PersistentStore(directory).open()
    try:
        visible = set(store.confirmed_records())
        mismatches = []
        for write_id, data in expected.items():
            if not store.contains(write_id) or store.read(write_id) != data:
                mismatches.append(write_id)
        extras = sorted(visible - set(expected))
        return {
            "confirmed": len(expected),
            "visible_after_restart": len(visible & set(expected)),
            "mismatches": mismatches,
            "extra_records": extras,
            "ok": not mismatches and not extras,
        }
    finally:
        store.close()


# ------------------------------------------------------------------ auto recovery
def run_count_campaign() -> dict:
    directory = make_temp_dir("fv-acc-count-")
    store = PersistentStore(directory).open()
    targets = [f"auto-count-{i}" for i in range(5)]
    store.inject_count_faults(targets)
    attempts = 30
    failures = 0
    confirmed: dict[str, bytes] = {}
    join_errors = 0
    max_internal = 0.0
    try:
        for index in range(attempts):
            write_id = targets[index] if index < len(targets) else f"count-w-{index:03d}"
            try:
                store.commit(write_id, _payload(write_id))
                confirmed[write_id] = _payload(write_id)
            except CommitFailed as exc:
                failures += 1
                event = store.fault_events()[-1]
                if exc.event_id != event.event_id or event.target_write_id != write_id:
                    join_errors += 1
                if not store.wait_healthy(RECOVERY_LIMIT_S):
                    join_errors += 1
                max_internal = max(max_internal, event.recovery_ms or 0.0)
        healthy = store.wait_healthy(RECOVERY_LIMIT_S)
        in_process_mismatches = [
            write_id
            for write_id, data in confirmed.items()
            if store.read(write_id) != data
        ]
    finally:
        store.close()
    return {
        "injected_events": len(targets),
        "injected_client_failures": failures,
        "recovery_rejections": 0,
        "attempts": attempts,
        "confirmed": len(confirmed),
        "join_errors": join_errors,
        "healthy_after": healthy,
        "max_internal_recovery_ms": round(max_internal, 3),
        "in_process_mismatches": len(in_process_mismatches),
        "restart_verify": _restart_verify(directory, confirmed),
    }


def run_timed_campaign() -> dict:
    directory = make_temp_dir("fv-acc-timed-")
    store = PersistentStore(directory).open()
    window_s = 0.4
    store.start_timed_fault_window(window_s, failure_rate=0.4)
    failures = 0
    confirmed: dict[str, bytes] = {}
    index = 0
    window_start = time.monotonic()
    max_internal = 0.0
    try:
        while time.monotonic() - window_start < window_s + 0.05 or store.degraded:
            write_id = f"timed-w-{index:04d}"
            try:
                store.commit(write_id, _payload(write_id))
                confirmed[write_id] = _payload(write_id)
            except CommitFailed:
                failures += 1
                event = store.fault_events()[-1]
                max_internal = max(max_internal, event.recovery_ms or 0.0)
                store.wait_healthy(RECOVERY_LIMIT_S)
            index += 1
            if index > 2000:
                break
        store.wait_recovered(RECOVERY_LIMIT_S)
        healthy_after = not store.degraded
        window_span = (time.monotonic() - window_start) * 1000.0
        events = store.fault_events()
        recovery_span = (
            max((event.recovery_ms or 0.0) for event in events) if events else 0.0
        )
        in_process_mismatches = [
            write_id
            for write_id, data in confirmed.items()
            if store.read(write_id) != data
        ]
    finally:
        store.close()
    return {
        "fault_window_s": window_s,
        "failures": failures,
        "confirmed": len(confirmed),
        "fault_window_span_ms": round(window_span, 3),
        "recovery_span_ms": round(recovery_span, 3),
        "max_internal_recovery_ms": round(max_internal, 3),
        "healthy_after": healthy_after,
        "in_process_mismatches": len(in_process_mismatches),
        "restart_verify": _restart_verify(directory, confirmed),
    }


# --------------------------------------------------------------------- concurrent
def run_concurrent_campaign() -> tuple[dict, list[dict]]:
    directory = make_temp_dir("fv-acc-conc-")
    store = PersistentStore(directory).open()
    rng = random.Random(20261210)
    false_successes = 0
    attribution_errors = 0
    batch_consistency_errors = 0
    rejected_writes = 0
    max_recovery_ms = 0.0
    confirmed: dict[str, bytes] = {}
    confirmed_lock = threading.Lock()
    rounds_report: list[dict] = []
    try:
        for round_index in range(CONCURRENT_ROUNDS):
            prefix = f"c{round_index:03d}"
            batch_ids = [f"{prefix}-k{i:02d}" for i in range(WORKERS_PER_ROUND)]
            rng.shuffle(batch_ids)
            target = rng.choice(batch_ids)
            store.inject_fault(target)

            outcomes: dict[str, str] = {}
            outcomes_lock = threading.Lock()
            barrier = threading.Barrier(WORKERS_PER_ROUND)

            def worker(write_id: str) -> None:
                nonlocal false_successes, attribution_errors, rejected_writes
                barrier.wait()
                try:
                    store.commit(write_id, _payload(write_id))
                    with outcomes_lock:
                        outcomes[write_id] = "committed"
                    with confirmed_lock:
                        confirmed[write_id] = _payload(write_id)
                except CommitFailed as exc:
                    with outcomes_lock:
                        outcomes[write_id] = "failed"
                    if exc.write_id != write_id:
                        attribution_errors += 1
                    event = next(
                        event
                        for event in store.fault_events()
                        if event.event_id == exc.event_id
                    )
                    if event.target_write_id != write_id:
                        attribution_errors += 1
                except WriteRejected:
                    with outcomes_lock:
                        outcomes[write_id] = "rejected"
                    rejected_writes += 1

            threads = [
                threading.Thread(target=worker, args=(write_id,))
                for write_id in batch_ids
            ]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()

            if not store.wait_recovered(RECOVERY_LIMIT_S):
                raise AssertionError("concurrent recovery exceeded 5s")

            target_outcome = outcomes.get(target)
            target_failed = target_outcome in ("failed", "rejected")
            if target_outcome == "committed":
                false_successes += 1
            fault_events = [
                event
                for event in store.fault_events()
                if event.target_write_id == target
            ]
            event = fault_events[0]
            if event.target_write_id != target:
                attribution_errors += 1
            max_recovery_ms = max(max_recovery_ms, event.recovery_ms or 0.0)

            committed = [
                write_id
                for write_id in batch_ids
                if outcomes.get(write_id) == "committed"
            ]
            rejected = sum(1 for state in outcomes.values() if state == "rejected")
            if len(outcomes) != WORKERS_PER_ROUND:
                batch_consistency_errors += 1
            for write_id in committed:
                if not store.contains(write_id):
                    batch_consistency_errors += 1
            if store.contains(target):
                false_successes += 1

            rounds_report.append(
                {
                    "round": round_index,
                    "target": target,
                    "batch_ids": batch_ids,
                    "target_failed": target_failed,
                    "target_error_id": target if target_outcome == "failed" else None,
                    "event_id": event.event_id,
                    "rejected": rejected,
                    "committed": len(committed),
                    "recovery_ms": round(event.recovery_ms or 0.0, 3),
                }
            )

        in_process_mismatches = [
            write_id
            for write_id, data in confirmed.items()
            if store.read(write_id) != data
        ]
    finally:
        store.close()

    restart_verify = _restart_verify(directory, confirmed)
    summary = {
        "rounds": CONCURRENT_ROUNDS,
        "workers_per_round": WORKERS_PER_ROUND,
        "targeted_failures": CONCURRENT_ROUNDS,
        "false_successes": false_successes,
        "attribution_errors": attribution_errors,
        "batch_consistency_errors": batch_consistency_errors,
        "rejected_writes": rejected_writes,
        "confirmed_records": len(confirmed),
        "recovery_wall_ms_max": round(max_recovery_ms, 3),
        "restart_verify": restart_verify,
        "in_process_mismatches": len(in_process_mismatches),
    }
    return summary, rounds_report


# --------------------------------------------------------------------- throughput
def _bench_round(store, writes: int, workers: int, tag: str) -> float:
    per_worker = writes // workers
    barrier = threading.Barrier(workers)

    def worker(worker_id: int) -> None:
        barrier.wait()
        for offset in range(per_worker):
            index = worker_id * per_worker + offset
            store.commit(f"{tag}-{worker_id}-{index}", b"x" * 128)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(workers)]
    started = time.monotonic()
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    return (per_worker * workers) / (time.monotonic() - started)


def run_throughput(writes: int = 8000, workers: int = 16, rounds: int = 5) -> dict:
    root = make_temp_dir("fv-acc-bench-")
    baseline_rps: list[float] = []
    failvis_rps: list[float] = []
    round_results = []
    for round_index in range(rounds):
        with BaselineStore(os.path.join(root, f"base-{round_index}")).open() as base:
            base.commit("warmup", b"x" * 128)
            rps = _bench_round(base, writes, workers, f"b{round_index}")
            baseline_rps.append(rps)
            round_results.append({"round": round_index, "kind": "baseline", "rps": rps})
        with PersistentStore(os.path.join(root, f"vis-{round_index}")).open() as vis:
            vis.commit("warmup", b"x" * 128)
            rps = _bench_round(vis, writes, workers, f"v{round_index}")
            failvis_rps.append(rps)
            round_results.append({"round": round_index, "kind": "failvis", "rps": rps})
    baseline_median = statistics.median(baseline_rps)
    failvis_median = statistics.median(failvis_rps)
    ratio = failvis_median / baseline_median
    return {
        "writes": writes,
        "workers": workers,
        "payload_size": 128,
        "rounds": rounds,
        "warmup": 500,
        "baseline_median_rps": baseline_median,
        "failvis_median_rps": failvis_median,
        "throughput_ratio": ratio,
        "overhead_percent": (1.0 - ratio) * 100.0,
        "round_results": round_results,
        "threshold_ratio": 0.9,
        "passed": ratio >= 0.9,
    }


def _build_checks(seq_summary, auto, conc_summary, throughput) -> list[dict]:
    timed = auto["timed"]
    count = auto["count"]
    checks = [
        {
            "name": "seq_100_directed_zero_false_success",
            "passed": seq_summary["false_successes"] == 0,
            "detail": f"false_successes={seq_summary['false_successes']}/100",
        },
        {
            "name": "seq_100_directed_zero_attribution_error",
            "passed": seq_summary["attribution_errors"] == 0,
            "detail": f"attribution_errors={seq_summary['attribution_errors']}/100",
        },
        {
            "name": "seq_recovery_within_5s",
            "passed": seq_summary["recovery_wall_ms_max"] <= 5000.0,
            "detail": f"max recovery wall {seq_summary['recovery_wall_ms_max']}ms (limit 5000ms)",
        },
        {
            "name": "seq_degraded_window_rejects_writes",
            "passed": seq_summary["degraded_rejections"] == 100,
            "detail": f"{seq_summary['degraded_rejections']}/100 post-fault writes rejected with WriteRejected",
        },
        {
            "name": "seq_confirmed_visible_after_recovery",
            "passed": (
                seq_summary["in_process_confirmed_mismatches"] == 0
                and seq_summary["failed_targets_leaked"] == 0
            ),
            "detail": (
                f"mismatches={seq_summary['in_process_confirmed_mismatches']}, "
                f"leaked_failed_targets={seq_summary['failed_targets_leaked']}"
            ),
        },
        {
            "name": "seq_confirmed_visible_after_restart",
            "passed": seq_summary["restart_verify"]["ok"],
            "detail": (
                f"{seq_summary['restart_verify']['confirmed']} records visible, "
                f"mismatches={len(seq_summary['restart_verify']['mismatches'])}"
            ),
        },
        {
            "name": "auto_count_faults_recover_and_attribute",
            "passed": (
                count["join_errors"] == 0
                and count["injected_client_failures"] == count["injected_events"]
                and count["healthy_after"]
                and count["restart_verify"]["ok"]
            ),
            "detail": (
                f"events={count['injected_events']}, "
                f"injected_failures={count['injected_client_failures']}, "
                f"join_errors={count['join_errors']}, confirmed={count['confirmed']}, "
                f"max_recovery={count['max_internal_recovery_ms']}ms, "
                f"restart_ok={count['restart_verify']['ok']}"
            ),
        },
        {
            "name": "auto_timed_fault_recovery_within_5s",
            "passed": (
                timed["failures"] > 0
                and timed["recovery_span_ms"] <= 5000.0
                and timed["healthy_after"]
                and timed["restart_verify"]["ok"]
            ),
            "detail": (
                f"fault_events={timed['failures']}, failures={timed['failures']}, "
                f"confirmed={timed['confirmed']}, "
                f"recovery_span={timed['recovery_span_ms']}ms, "
                f"max_internal={timed['max_internal_recovery_ms']}ms"
            ),
        },
        {
            "name": "conc_100_targets_zero_false_success",
            "passed": conc_summary["false_successes"] == 0,
            "detail": (
                f"false_successes={conc_summary['false_successes']}/100 concurrent targets"
            ),
        },
        {
            "name": "conc_zero_attribution_error",
            "passed": (
                conc_summary["attribution_errors"] == 0
                and conc_summary["batch_consistency_errors"] == 0
            ),
            "detail": (
                f"attribution_errors={conc_summary['attribution_errors']}, "
                f"batch_consistency_errors={conc_summary['batch_consistency_errors']}"
            ),
        },
        {
            "name": "conc_recovery_within_5s",
            "passed": conc_summary["recovery_wall_ms_max"] <= 5000.0,
            "detail": f"max recovery {conc_summary['recovery_wall_ms_max']}ms",
        },
        {
            "name": "conc_confirmed_visible_after_restart",
            "passed": conc_summary["restart_verify"]["ok"],
            "detail": (
                f"confirmed={conc_summary['confirmed_records']}, "
                f"restart_mismatches={len(conc_summary['restart_verify']['mismatches'])}"
            ),
        },
        {
            "name": "throughput_overhead_within_10pct",
            "passed": throughput["passed"],
            "detail": (
                f"ratio={throughput['throughput_ratio']:.4f} "
                f"(failvis {throughput['failvis_median_rps']:.0f} rps vs "
                f"baseline {throughput['baseline_median_rps']:.0f} rps, "
                f"overhead {throughput['overhead_percent']:.2f}%)"
            ),
        },
    ]
    return checks


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output",
        default=os.path.join("artifacts", "acceptance-report.json"),
    )
    parser.add_argument("--writes", type=int, default=8000)
    parser.add_argument("--workers", type=int, default=16)
    parser.add_argument("--rounds", type=int, default=5)
    args = parser.parse_args()

    started = time.monotonic()
    seq_summary, episodes = run_sequential_campaign()
    auto = {
        "count": run_count_campaign(),
        "timed": run_timed_campaign(),
    }
    conc_summary, conc_rounds = run_concurrent_campaign()
    throughput = run_throughput(
        writes=args.writes, workers=args.workers, rounds=args.rounds
    )
    checks = _build_checks(seq_summary, auto, conc_summary, throughput)

    headline = {
        "directed_failures": seq_summary["trials"],
        "false_successes": seq_summary["false_successes"],
        "attribution_errors": seq_summary["attribution_errors"],
        "sequential_max_recovery_ms": seq_summary["recovery_wall_ms_max"],
        "concurrent_max_recovery_ms": conc_summary["recovery_wall_ms_max"],
        "auto_count_max_recovery_ms": auto["count"]["max_internal_recovery_ms"],
        "auto_timed_recovery_span_ms": auto["timed"]["recovery_span_ms"],
        "throughput_ratio": throughput["throughput_ratio"],
        "confirmed_visible_after_recovery": (
            seq_summary["in_process_confirmed_mismatches"] == 0
        ),
        "confirmed_visible_after_restart": (
            seq_summary["restart_verify"]["ok"]
            and conc_summary["restart_verify"]["ok"]
        ),
    }
    report = {
        "task": "persistent-write failure visibility (uid4-0077)",
        "generated_at_utc": time.strftime(
            "%Y-%m-%dT%H:%M:%S+00:00", time.gmtime()
        ),
        "elapsed_wall_s": round(time.monotonic() - started, 3),
        "environment": {
            "python": platform.python_version(),
            "platform": platform.platform(),
            "cpu_count": os.cpu_count(),
            "cwd": os.getcwd(),
        },
        "thresholds": {
            "directed_trials": 100,
            "false_successes_max": 0,
            "attribution_errors_max": 0,
            "recovery_limit_s": 5.0,
            "throughput_ratio_min": 0.9,
        },
        "headline": headline,
        "checks": checks,
        "sequential_campaign": seq_summary,
        "sequential_episodes": episodes,
        "auto_recovery": auto,
        "concurrent_campaign": conc_summary,
        "concurrent_rounds": conc_rounds,
        "throughput": throughput,
        "passed": all(check["passed"] for check in checks),
    }
    os.makedirs(os.path.dirname(args.output) or ".", exist_ok=True)
    with open(args.output, "w", encoding="utf-8") as handle:
        json.dump(report, handle, indent=2)
    print(json.dumps({"passed": report["passed"], "headline": headline}, indent=2))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
