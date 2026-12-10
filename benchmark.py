"""LiveCut benchmark: runs a full online migration and checks all gates.

Gates:
  throughput_ratio_gte_0_8      dual-write throughput >= 80% of baseline
  cutover_lte_10s               cutover completes within 10 seconds
  backfill_lte_300s             backfill extension within 5 minutes
  data_diff_zero                zero row/message differences after cutover
  silent_pk_overwrite_zero      zero silent primary-key overwrites
  write_failure_rate_lt_0_1pct  frontdoor write failure rate < 0.1%

Usage: python3 benchmark.py
"""

from __future__ import annotations

import json
import statistics
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

from livecut import integrity
from livecut.backfill import Backfill
from livecut.cutover import CutoverCoordinator
from livecut.frontdoor import Frontdoor
from livecut.relay import Outbox, Relay
from livecut.stores import SimulatedDB, SimulatedMQ

CONFIG = {
    "rows": 30000,
    "updates_per_trial": 60000,
    "trials": 5,
    "batch_size": 1000,
    "messages_per_trial": 20000,
    "queue_trials": 5,
    "message_batch_size": 250,
    "mq_seed": 3000,
    "backfill_budget_seconds": 300.0,
    "cutover_budget_seconds": 10.0,
    "relay_mode": "process",
    "relay_interval_seconds": 0.05,
    "relay_batch_ops": 10,
    "sampling": "interleaved_baseline_then_dual",
}

ARTIFACTS = Path(__file__).parent / "artifacts"


def measure_db_throughput(frontdoor: Frontdoor) -> dict:
    updates, trials, rows = CONFIG["updates_per_trial"], CONFIG["trials"], CONFIG["rows"]
    base_rates, dual_rates, ratios = [], [], []
    base_secs, dual_secs = [], []
    for _ in range(trials):
        frontdoor.set_mode("source")
        start = time.monotonic()
        for i in range(updates):
            frontdoor.write(f"k{i % rows}", f"base-{i}")
        base = time.monotonic() - start
        frontdoor.set_mode("dual")
        start = time.monotonic()
        for i in range(updates):
            frontdoor.write(f"k{i % rows}", f"dual-{i}")
        dual = time.monotonic() - start
        base_rates.append(updates / base)
        dual_rates.append(updates / dual)
        ratios.append(dual_rates[-1] / base_rates[-1])
        base_secs.append(base)
        dual_secs.append(dual)
    return {
        "db_baseline_ops_per_second": statistics.mean(base_rates),
        "db_dual_ops_per_second": statistics.mean(dual_rates),
        "db_ratio": statistics.median(ratios),
        "db_trial_ratios": ratios,
        "db_samples_seconds": [statistics.mean(base_secs), statistics.mean(dual_secs)],
    }


def measure_mq_throughput(source_mq: SimulatedMQ, target_mq: SimulatedMQ) -> dict:
    messages, trials = CONFIG["messages_per_trial"], CONFIG["queue_trials"]
    batch = CONFIG["message_batch_size"]
    pool = ThreadPoolExecutor(max_workers=4)
    base_rates, dual_rates, ratios = [], [], []
    base_secs, dual_secs = [], []

    def publish_source_batch(t: int, lo: int, hi: int) -> None:
        for i in range(lo, hi):
            source_mq.publish(f"mq-dual-{t}-{i}", f"payload-{i}", revision=i)

    for t in range(trials):
        start = time.monotonic()
        for i in range(messages):
            source_mq.publish(f"mq-base-{t}-{i}", f"payload-{i}", revision=i)
        base = time.monotonic() - start
        start = time.monotonic()
        futures = []
        for lo in range(0, messages, batch):
            hi = min(lo + batch, messages)
            futures.append(pool.submit(publish_source_batch, t, lo, hi))
            for i in range(lo, hi):
                target_mq.publish(f"mq-dual-{t}-{i}", f"payload-{i}", revision=i)
        for fut in futures:
            fut.result()
        dual = time.monotonic() - start
        base_rates.append(messages / base)
        dual_rates.append(messages / dual)
        ratios.append(dual_rates[-1] / base_rates[-1])
        base_secs.append(base)
        dual_secs.append(dual)
    pool.shutdown()
    return {
        "mq_baseline_ops_per_second": statistics.mean(base_rates),
        "mq_dual_ops_per_second": statistics.mean(dual_rates),
        "mq_ratio": statistics.median(ratios),
        "mq_trial_ratios": ratios,
        "mq_samples_seconds": [statistics.mean(base_secs), statistics.mean(dual_secs)],
    }


def db_checksum(db: SimulatedDB) -> int:
    return hash(tuple((r.pk, r.value, r.revision) for r in db.scan()))


def main() -> int:
    source_db = SimulatedDB("db-a")
    target_db = SimulatedDB("db-b")
    source_mq = SimulatedMQ("mq-a")
    target_mq = SimulatedMQ("mq-b")
    outbox = Outbox()
    frontdoor = Frontdoor(source_db, target_db, source_mq, target_mq, outbox)
    relay = Relay(
        outbox,
        target_db,
        target_mq,
        interval_seconds=CONFIG["relay_interval_seconds"],
        batch_ops=CONFIG["relay_batch_ops"],
    )
    relay.start()

    print("[1/6] seeding source stores ...")
    frontdoor.set_mode("source")
    for i in range(CONFIG["rows"]):
        frontdoor.write(f"k{i}", f"seed-{i}")
    for i in range(CONFIG["mq_seed"]):
        source_mq.publish(f"mq-seed-{i}", f"seed-payload-{i}", revision=i)

    print("[2/6] measuring db throughput (interleaved baseline/dual) ...")
    db_tp = measure_db_throughput(frontdoor)
    print("[3/6] measuring mq throughput (interleaved baseline/dual) ...")
    mq_tp = measure_mq_throughput(source_mq, target_mq)

    print("[4/6] dual-write with injected target faults, then backfill ...")
    frontdoor.set_mode("dual")
    target_db.inject_faults(1)
    target_mq.inject_faults(1)
    injected_faults = 2
    for i in range(200):
        frontdoor.write(f"fault-probe-{i}", f"fv-{i}")
    backfill = Backfill(source_db, target_db, source_mq, target_mq,
                        batch_size=CONFIG["batch_size"])
    bf_report = backfill.run()

    print("[5/6] cutover ...")
    cutover = CutoverCoordinator(frontdoor, relay,
                                 budget_seconds=CONFIG["cutover_budget_seconds"])
    co_report = cutover.execute()
    relay.stop()

    print("[6/6] integrity verification ...")
    preflight_match = db_checksum(source_db) == db_checksum(target_db)
    report = integrity.IntegrityReport()
    report.db_checked, db_diffs = integrity.compare_dbs(source_db, target_db)
    report.mq_checked, mq_diffs = integrity.compare_mqs(source_mq, target_mq)
    report.data_diff_count = db_diffs + mq_diffs
    report.conflict_probe = integrity.run_conflict_probes(target_db)
    report.pk_silent_overwrite_count = report.conflict_probe.silent_overwrites
    report.outbox_conflicts = bf_report.db_conflicts
    report.preflight_checksum_match = preflight_match

    failure_rate = frontdoor.writes_failed / max(frontdoor.writes_total, 1)
    result = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "config": CONFIG,
        "throughput": {
            **db_tp,
            **mq_tp,
            "service_ratio": db_tp["db_ratio"],
        },
        "backfill": {
            "elapsed_seconds": bf_report.elapsed_seconds,
            "db_scanned": bf_report.db_scanned,
            "mq_scanned": bf_report.mq_scanned,
            "completed": bf_report.completed,
            "extension_seconds": bf_report.extension_seconds,
        },
        "cutover": {
            "elapsed_seconds": co_report.elapsed_seconds,
            "db_pending": co_report.db_pending,
            "mq_pending": co_report.mq_pending,
            "mode": co_report.mode,
        },
        "integrity": {
            "db_checked": report.db_checked,
            "mq_checked": report.mq_checked,
            "data_diff_count": report.data_diff_count,
            "pk_silent_overwrite_count": report.pk_silent_overwrite_count,
            "conflict_probe": {
                "probes": report.conflict_probe.probes,
                "silent_overwrites": report.conflict_probe.silent_overwrites,
                "foreign_row_preserved": report.conflict_probe.foreign_row_preserved,
                "same_rev_row_preserved": report.conflict_probe.same_rev_row_preserved,
            },
            "outbox_conflicts": report.outbox_conflicts,
            "preflight_checksum_match": report.preflight_checksum_match,
        },
        "writes": {
            "total": frontdoor.writes_total,
            "failures": frontdoor.writes_failed,
            "failure_rate": failure_rate,
        },
        "fault_recovery": {
            "injected_target_faults": injected_faults,
            "retry_signals": frontdoor.retries + relay.retry_signals,
            "outbox_enqueued": outbox.enqueued,
            "outbox_delivered": relay.delivered,
        },
    }
    gates = evaluate_gates(result)
    result["gates"] = gates
    write_reports(result, gates)
    return 0 if all(g["result"] == "PASS" for g in gates) else 1


def evaluate_gates(result: dict) -> list[dict]:
    tp, bf, co, ig, wr = (
        result["throughput"],
        result["backfill"],
        result["cutover"],
        result["integrity"],
        result["writes"],
    )
    checks = [
        ("throughput_ratio_gte_0_8", tp["service_ratio"], 0.8,
         tp["service_ratio"] >= 0.8),
        ("cutover_lte_10s", co["elapsed_seconds"], 10.0,
         co["elapsed_seconds"] <= 10.0),
        ("backfill_lte_300s", bf["elapsed_seconds"], 300.0,
         bf["elapsed_seconds"] <= 300.0),
        ("data_diff_zero", ig["data_diff_count"], 0,
         ig["data_diff_count"] == 0),
        ("silent_pk_overwrite_zero", ig["pk_silent_overwrite_count"], 0,
         ig["pk_silent_overwrite_count"] == 0),
        ("write_failure_rate_lt_0_1pct", wr["failure_rate"], 0.001,
         wr["failure_rate"] < 0.001),
    ]
    return [
        {"gate": name, "actual": actual, "target": target,
         "result": "PASS" if ok else "FAIL"}
        for name, actual, target, ok in checks
    ]


def write_reports(result: dict, gates: list[dict]) -> None:
    ARTIFACTS.mkdir(exist_ok=True)
    (ARTIFACTS / "benchmark.json").write_text(json.dumps(result, indent=2))

    tp, bf, co, ig, wr, fr = (
        result["throughput"], result["backfill"], result["cutover"],
        result["integrity"], result["writes"], result["fault_recovery"],
    )
    lines = [
        "# LiveCut Benchmark",
        "",
        f"Generated: `{result['generated_at']}`",
        "",
        "| Gate | Actual | Target | Result |",
        "|---|---:|---:|---|",
    ]
    for g in gates:
        lines.append(
            f"| `{g['gate']}` | {g['actual']:.4f} | {g['target']:.4f} | {g['result']} |"
        )
    lines += [
        "",
        "## Throughput",
        "",
        f"- DB baseline: {tp['db_baseline_ops_per_second']:.0f} ops/s",
        f"- DB dual-write: {tp['db_dual_ops_per_second']:.0f} ops/s",
        f"- DB ratio: {tp['db_ratio']:.4f}",
        f"- MQ baseline: {tp['mq_baseline_ops_per_second']:.0f} ops/s",
        f"- MQ dual-write: {tp['mq_dual_ops_per_second']:.0f} ops/s",
        f"- MQ ratio: {tp['mq_ratio']:.4f}",
        "",
        "## Migration",
        "",
        f"- Backfill: {bf['elapsed_seconds']:.3f}s",
        f"- Cutover: {co['elapsed_seconds']:.3f}s",
        f"- DB rows checked: {ig['db_checked']}",
        f"- MQ messages checked: {ig['mq_checked']}",
        f"- Data differences: {ig['data_diff_count']}",
        f"- Silent PK overwrites: {ig['pk_silent_overwrite_count']}",
        f"- Conflict probes: {ig['conflict_probe']['probes']} "
        f"(foreign preserved={ig['conflict_probe']['foreign_row_preserved']}, "
        f"same-rev preserved={ig['conflict_probe']['same_rev_row_preserved']})",
        "",
        "## Fault Recovery",
        "",
        f"- Injected target faults: {fr['injected_target_faults']}",
        f"- Retry signals: {fr['retry_signals']}",
        f"- Frontdoor write failures: {wr['failures']}",
        f"- Write failure rate: {wr['failure_rate']:.6f}",
        "",
    ]
    (ARTIFACTS / "benchmark.md").write_text("\n".join(lines))
    for g in gates:
        print(f"  {g['gate']}: {g['actual']:.4f} (target {g['target']}) -> {g['result']}")


if __name__ == "__main__":
    raise SystemExit(main())
