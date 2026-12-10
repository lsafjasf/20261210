"""Benchmark harness for the slot-capped task executor.

Runs a mixed workload (fast async CPU, fast sync CPU, timers, dependency
chains, HIGH tasks on slow dependencies, LOW-value tasks) against
``task_executor.TaskExecutor`` and verifies the service gates:

1. queued task completion rate is 100%
2. p99 end-to-end latency below 250 ms
3. RSS memory below 256 MiB
4. fixed slot thread cap (no thread-count growth to escape limits)
5. slow dependency online bypass with slot reallocation
6. LOW-value aging within the 30 s deferral policy

Usage: ``python3 benchmark.py --profile quick|full --mode local|benchmark``
Artifacts are written to ``artifacts/``.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import platform
import statistics
import sys
import time
from datetime import datetime, timezone

import threading

from task_executor import (
    ExecutorConfig,
    ExecutorClosedError,
    Priority,
    TaskExecutor,
)

UID = "4-0010"
P99_LIMIT_MS = 250.0
LOW_POLICY_LIMIT_S = 30.0

PROFILES = {
    "quick": {
        "config": ExecutorConfig(
            max_slots=4,
            max_queue=12000,
            aging_tick_s=0.005,
            bypass_timeout_s=0.02,
            low_priority_defer_s=0.05,
        ),
        "workload": {
            "fast_async_cpu": 1024,
            "fast_sync_cpu": 128,
            "timer_async": 64,
            "dependency_chain": 64,
            "high_slow_dependencies": 8,
            "low_value": 256,
        },
    },
    "full": {
        "config": ExecutorConfig(
            max_slots=4,
            max_queue=12000,
            aging_tick_s=0.005,
            bypass_timeout_s=0.025,
            low_priority_defer_s=0.08,
        ),
        "workload": {
            "fast_async_cpu": 4096,
            "fast_sync_cpu": 512,
            "timer_async": 256,
            "dependency_chain": 256,
            "high_slow_dependencies": 32,
            "low_value": 1024,
        },
    },
}

# Simulated dependency is ~200x slower than the bypass timeout, so the
# primary route never wins inside the benchmark window.
SLOW_DEPENDENCY_DELAY_S = 5.0
TIMER_DELAY_S = 0.008


def cpu_burst(iterations: int) -> int:
    total = 0
    for i in range(iterations):
        total += (i * 2654435761) & 0xFFFF
    return total


def make_sync_cpu_task():
    def task():
        return cpu_burst(4_000)

    return task


def make_fast_async_task():
    async def task():
        return cpu_burst(100)

    return task


def make_timer_task(executor: TaskExecutor):
    async def task():
        # A timer wait must not pin a slot: release it while sleeping.
        await executor.wait_without_slot(asyncio.sleep(TIMER_DELAY_S))
        return cpu_burst(100)

    return task


def make_slow_dependency_task(executor: TaskExecutor):
    async def dependency_call():
        await asyncio.sleep(SLOW_DEPENDENCY_DELAY_S)
        return "primary-value"

    async def task():
        cpu_burst(200)
        outcome = await executor.run_dependency_with_bypass(
            dependency_call(), fallback=lambda: "cached-fallback"
        )
        return {"route": outcome.route, "value": outcome.value}

    return task


def make_low_value_task():
    async def task():
        return cpu_burst(100)

    return task


def make_low_value_sync_task():
    """Slot-bound LOW task used by the aging scenario."""

    def task():
        return cpu_burst(100)

    return task


class ChainFactory:
    """Dependency-chain tasks: each root submits one follow-up on completion."""

    def __init__(self, executor: TaskExecutor, followups: list):
        self._executor = executor
        self._followups = followups

    def make_root(self):
        async def root():
            cpu_burst(200)
            handle = self._executor.submit(
                self.make_followup(), category="dependency_chain"
            )
            self._followups.append(handle)
            return handle.task_id

        return root

    def make_followup(self):
        async def followup():
            return cpu_burst(200)

        return followup


def percentile(sorted_values, pct):
    if not sorted_values:
        return 0.0
    rank = max(1, int(round(pct / 100.0 * len(sorted_values) + 0.5)))
    return sorted_values[min(rank, len(sorted_values)) - 1]


def latency_stats(samples_ms):
    ordered = sorted(samples_ms)
    return {
        "count": len(ordered),
        "max_ms": round(ordered[-1], 3) if ordered else 0.0,
        "mean_ms": round(statistics.fmean(ordered), 3) if ordered else 0.0,
        "p50_ms": round(percentile(ordered, 50), 3),
        "p95_ms": round(percentile(ordered, 95), 3),
        "p99_ms": round(percentile(ordered, 99), 3),
    }


def run_workload(executor: TaskExecutor, workload: dict):
    """Submit the mixed workload and collect per-category handles."""
    handles = []
    submit_latencies_ms = []

    def submit(fn, priority, category):
        start = time.perf_counter()
        handle = executor.submit(fn, priority=priority, category=category)
        submit_latencies_ms.append((time.perf_counter() - start) * 1000.0)
        handles.append(handle)
        return handle

    # LOW-value tasks first: with free capacity they run immediately (the
    # deferral policy only bites under contention, proven by the aging
    # scenario).  Slot-bound sync work goes last so async categories never
    # queue behind it in the ready heap.
    for _ in range(workload["low_value"]):
        submit(make_low_value_task(), Priority.LOW, "low_value")
    for _ in range(workload["fast_async_cpu"]):
        submit(make_fast_async_task(), Priority.NORMAL, "fast_async_cpu")
    for _ in range(workload["timer_async"]):
        submit(make_timer_task(executor), Priority.NORMAL, "timer_async")

    followups = []
    chain_factory = ChainFactory(executor, followups)
    for _ in range(workload["dependency_chain"] // 2):
        submit(chain_factory.make_root(), Priority.NORMAL, "dependency_chain")

    for _ in range(workload["high_slow_dependencies"]):
        submit(
            make_slow_dependency_task(executor),
            Priority.HIGH,
            "slow_dependency",
        )
    for _ in range(workload["fast_sync_cpu"]):
        submit(make_sync_cpu_task(), Priority.NORMAL, "fast_sync_cpu")

    # Chain follow-ups are submitted by the roots as they complete.
    expected = sum(workload[key] for key in workload)
    deadline = time.monotonic() + 30.0
    while len(handles) + len(followups) < expected:
        if time.monotonic() > deadline:
            raise TimeoutError("dependency chains did not finish submitting")
        time.sleep(0.001)
    handles.extend(followups)

    for handle in handles:
        handle.future.result(timeout=30.0)
    return handles, submit_latencies_ms


def run_aging_scenario(config: ExecutorConfig) -> dict:
    """Prove LOW tasks cannot starve behind a stream of NORMAL work.

    A single-slot executor is kept busy with back-to-back NORMAL tasks
    while 25 LOW tasks wait; aging must promote them within the deferral
    limit (accelerated here; the production policy default is 30 s).
    """
    scenario_config = ExecutorConfig(
        max_slots=1,
        max_queue=1000,
        aging_tick_s=config.aging_tick_s,
        bypass_timeout_s=config.bypass_timeout_s,
        low_priority_defer_s=config.low_priority_defer_s,
    )
    low_count = 25
    normal_work_s = 0.02
    executor = TaskExecutor(scenario_config)
    executor.start()
    try:
        stop_stream = threading.Event()

        def normal_task():
            # ~10ms of NORMAL work per task.  The stream re-submits itself
            # from inside the slot thread, so the next NORMAL task is
            # already queued before this one's completion is processed;
            # a LOW task can never slip into a scheduling gap.
            cpu_burst(350_000)
            if not stop_stream.is_set():
                try:
                    executor.submit(
                        normal_task, priority=Priority.NORMAL, category="normal"
                    )
                except ExecutorClosedError:
                    pass

        # Occupy the single slot with NORMAL work first so the LOW tasks
        # genuinely have to wait behind the stream.
        first_normal = executor.submit(
            normal_task, priority=Priority.NORMAL, category="normal"
        )
        while not first_normal.started_at:
            time.sleep(0.0005)

        # LOW tasks here are slot-bound so they genuinely contend with the
        # NORMAL stream for the single execution slot.
        low_handles = [
            executor.submit(
                make_low_value_sync_task(),
                priority=Priority.LOW,
                category="low_value",
            )
            for _ in range(low_count)
        ]
        first_low = low_handles[0]

        # The NORMAL stream keeps the slot busy until every LOW task has
        # started; without aging they would never run at all.
        deadline = time.monotonic() + 10.0
        while not all(h.started_at for h in low_handles):
            if time.monotonic() > deadline:
                break
            time.sleep(0.001)
        stop_stream.set()
        for handle in low_handles:
            handle.future.result(timeout=10.0)
        metrics = executor.metrics
        low_completed = sum(
            1 for h in low_handles if h.future.done() and not h.future.cancelled()
        )
    finally:
        executor.shutdown()

    low_start_ms = (first_low.started_at - first_low.enqueued_at) * 1000.0
    low_latency_ms = (first_low.completed_at - first_low.enqueued_at) * 1000.0
    limit_ms = config.low_priority_defer_s * 1000.0
    # Promotion happens on an aging tick; the LOW task then waits at most one
    # in-flight NORMAL task for the single slot.
    margin_ms = limit_ms + normal_work_s * 1000.0 + 100.0
    passed = (
        metrics["aging_promotions"] >= low_count
        and low_completed == low_count
        and low_start_ms <= margin_ms
        and metrics["failed"] == 0
    )
    detail = (
        f"LOW task started after {low_start_ms:.1f}ms under one slot of "
        f"NORMAL work; accelerated aging limit={limit_ms:.0f}ms; "
        f"default policy={LOW_POLICY_LIMIT_S:.1f}s"
    )
    return {
        "passed": passed,
        "completed": low_completed,
        "low_start_ms": round(low_start_ms, 3),
        "low_latency_ms": round(low_latency_ms, 3),
        "accelerated_limit_s": config.low_priority_defer_s,
        "policy_limit_s_default": LOW_POLICY_LIMIT_S,
        "aging_promotions": metrics["aging_promotions"],
        "detail": detail,
    }


def evaluate_gates(
    config: ExecutorConfig,
    workload: dict,
    handles,
    snapshot: dict,
    latency: dict,
    aging_scenario: dict,
    low_start_max_ms: float,
):
    metrics = snapshot["metrics"]
    submitted = metrics["submitted"]
    completed = metrics["completed"]
    failures = metrics["failed"]
    gates = []

    completion_rate = completed / submitted if submitted else 0.0
    gates.append(
        {
            "name": "queued_task_completion_rate_100",
            "passed": completion_rate == 1.0 and failures == 0,
            "detail": (
                f"submitted={submitted} successful={completed} "
                f"rate={completion_rate:.4f} failures={failures} "
                f"drained={snapshot['outstanding'] == 0}"
            ),
            "metrics": {"completion_rate": completion_rate, "failures": failures},
        }
    )

    gates.append(
        {
            "name": "p99_latency_below_250ms",
            "passed": latency["p99_ms"] < P99_LIMIT_MS,
            "detail": (
                f"samples={latency['count']} p50={latency['p50_ms']}ms "
                f"p95={latency['p95_ms']}ms p99={latency['p99_ms']}ms "
                f"max={latency['max_ms']}ms limit={P99_LIMIT_MS:.0f}ms"
            ),
            "metrics": latency,
        }
    )

    memory = snapshot["memory"]
    limit_mib = config.memory_limit_mib
    gates.append(
        {
            "name": "memory_rss_below_256mib",
            "passed": memory["peak_rss_mib"] < limit_mib,
            "detail": (
                f"current_rss={memory['rss_mib']}MiB "
                f"peak_maxrss={memory['peak_rss_mib']}MiB limit={limit_mib}MiB"
            ),
            "metrics": {
                "rss_mib": memory["rss_mib"],
                "max_rss_mib": memory["peak_rss_mib"],
            },
        }
    )

    slot_threads = [
        name for name in snapshot["executor_threads"] if "-slot_" in name
    ]
    gates.append(
        {
            "name": "fixed_slot_thread_cap",
            "passed": (
                len(slot_threads) == config.max_slots
                and metrics["peak_slots"] <= config.max_slots
            ),
            "detail": (
                f"slot_threads={len(slot_threads)} capacity={config.max_slots} "
                f"peak_slots={metrics['peak_slots']} "
                f"executor_threads={snapshot['executor_threads']}"
            ),
            "metrics": {
                "capacity": config.max_slots,
                "slot_thread_count": len(slot_threads),
                "executor_threads": snapshot["executor_threads"],
                "slots": snapshot["slots"],
            },
        }
    )

    slow_handles = [h for h in handles if h.category == "slow_dependency"]
    routes = [h.future.result()["route"] for h in slow_handles]
    slow_count = workload["high_slow_dependencies"]
    gates.append(
        {
            "name": "slow_dependency_online_bypass_and_reallocation",
            "passed": (
                len(routes) == slow_count
                and all(route == "fallback" for route in routes)
                and metrics["bypasses"] == slow_count
                and metrics["dependency_timeouts"] == slow_count
                and metrics["slot_reallocations"] == slow_count
                and metrics["fallback_failures"] == 0
            ),
            "detail": (
                f"slow_tasks={slow_count} routes={routes} "
                f"bypasses={metrics['bypasses']} "
                f"timeouts={metrics['dependency_timeouts']} "
                f"slot_reallocations={metrics['slot_reallocations']}"
            ),
            "metrics": {
                "slow_tasks": slow_count,
                "routes": routes,
                **metrics,
            },
        }
    )

    gates.append(
        {
            "name": "low_value_aging_within_30s_policy",
            "passed": (
                aging_scenario["passed"]
                and low_start_max_ms < LOW_POLICY_LIMIT_S * 1000.0
            ),
            "detail": aging_scenario["detail"],
            "metrics": {
                "low_tasks": workload["low_value"],
                "low_start_max_ms": round(low_start_max_ms, 3),
                "policy_limit_s_default": LOW_POLICY_LIMIT_S,
                "accelerated_limit_s": config.low_priority_defer_s,
                "aging_scenario": aging_scenario,
            },
        }
    )
    return gates


def artifact_name(profile: str, mode: str) -> str:
    if mode == "local":
        return f"task-executor-{profile}-local.json"
    if profile == "full":
        return "task-executor-full-benchmark.json"
    return "task-executor-benchmark.json"


def run_profile(profile: str, mode: str, out_dir: str) -> dict:
    spec = PROFILES[profile]
    config: ExecutorConfig = spec["config"]
    workload: dict = spec["workload"]

    started = time.perf_counter()
    aging_scenario = run_aging_scenario(config)

    executor = TaskExecutor(config)
    executor.start()
    try:
        handles, submit_latencies_ms = run_workload(executor, workload)
        snapshot = executor.snapshot()
    finally:
        executor.shutdown()
    elapsed_s = time.perf_counter() - started

    latency_ms = [h.latency_s * 1000.0 for h in handles if h.latency_s]
    latency = latency_stats(latency_ms)

    categories = sorted({h.category for h in handles})
    category_latency = {
        category: latency_stats(
            [h.latency_s * 1000.0 for h in handles if h.category == category]
        )
        for category in categories
    }
    category_start_latency = {
        category: latency_stats(
            [
                h.queue_latency_s * 1000.0
                for h in handles
                if h.category == category and h.queue_latency_s is not None
            ]
        )
        for category in categories
    }
    low_start_max_ms = max(
        (
            h.queue_latency_s * 1000.0
            for h in handles
            if h.category == "low_value" and h.queue_latency_s is not None
        ),
        default=0.0,
    )

    gates = evaluate_gates(
        config, workload, handles, snapshot, latency, aging_scenario,
        low_start_max_ms,
    )
    failures = [gate["name"] for gate in gates if not gate["passed"]]

    artifact = {
        "uid": UID,
        "profile": profile,
        "generated_at_utc": datetime.now(timezone.utc).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        ),
        "python": platform.python_version(),
        "cpus": os.cpu_count(),
        "elapsed_s": round(elapsed_s, 3),
        "config": snapshot["config"],
        "workload": {
            **workload,
            "slot_capacity": config.max_slots,
            "bypass_timeout_s": config.bypass_timeout_s,
            "low_aging_s": config.low_priority_defer_s,
        },
        "latency": latency,
        "submit_latency": latency_stats(submit_latencies_ms),
        "category_latency": category_latency,
        "category_start_latency": category_start_latency,
        "aging_scenario": aging_scenario,
        "snapshot": snapshot,
        "gates": gates,
        "failures": failures,
        "all_passed": not failures,
    }

    os.makedirs(out_dir, exist_ok=True)
    path = os.path.join(out_dir, artifact_name(profile, mode))
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(artifact, fh, indent=1, sort_keys=False)
        fh.write("\n")
    return artifact, path


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", choices=sorted(PROFILES), default="quick")
    parser.add_argument("--mode", choices=["local", "benchmark"], default="local")
    parser.add_argument("--out-dir", default="artifacts")
    parser.add_argument(
        "--all", action="store_true", help="run every profile in benchmark mode"
    )
    args = parser.parse_args(argv)

    combos = (
        [("quick", "benchmark"), ("full", "benchmark")]
        if args.all
        else [(args.profile, args.mode)]
    )
    ok = True
    for profile, mode in combos:
        artifact, path = run_profile(profile, mode, args.out_dir)
        status = "PASS" if artifact["all_passed"] else "FAIL"
        print(
            f"[{status}] {profile}/{mode}: {len(artifact['failures'])} failing "
            f"gates, p99={artifact['latency']['p99_ms']}ms, "
            f"peak_rss={artifact['snapshot']['memory']['peak_rss_mib']}MiB "
            f"-> {path}"
        )
        ok = ok and artifact["all_passed"]
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
