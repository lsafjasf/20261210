#!/usr/bin/env python3
"""Gate benchmarks for the snapshot-roaming migration mode.

Reproduces the eight acceptance gates:
  1. memory_exact_zero_omit_dup_and_pinned_storm
  2. read_p99_within_100ms
  3. generation_switch_within_15s
  4. multi_generation_roam_chain
  5. fs_tree_migration_exact_and_read_p99
  6. temp_space_overhead_within_15pct
  7. migration_throughput_at_least_60pct_baseline
  8. new_snapshots_never_blocked_by_migration

Writes artifacts/benchmark-summary.json and exits non-zero if any gate fails.
"""
from __future__ import annotations

import json
import os
import platform
import random
import shutil
import sys
import tempfile
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from roam import Migrator, VersionedStore  # noqa: E402

ARTIFACTS = Path(__file__).resolve().parent.parent / "artifacts"
P99_LIMIT_MS = 100.0
SWITCH_LIMIT_S = 15.0
TEMP_LIMIT_RATIO = 0.15
THROUGHPUT_FLOOR = 0.60
SNAPSHOT_CREATE_LIMIT_MS = 25.0


def percentile_stats(samples_ms: list[float]) -> dict:
    data = sorted(samples_ms)
    n = len(data)

    def pct(q: float) -> float:
        if n == 1:
            return data[0]
        rank = q * (n - 1)
        low = int(rank)
        high = min(low + 1, n - 1)
        return data[low] + (data[high] - data[low]) * (rank - low)

    return {
        "count": n,
        "p50_ms": pct(0.50),
        "p95_ms": pct(0.95),
        "p99_ms": pct(0.99),
        "max_ms": data[-1],
        "mean_ms": sum(data) / n,
    }


def make_files(rng: random.Random, count: int, size_fn) -> dict[str, bytes]:
    return {
        f"dir-{i % 16:02d}/file-{i:04d}.bin": rng.randbytes(size_fn(i))
        for i in range(count)
    }


def timed_ms(fn):
    start = time.perf_counter()
    result = fn()
    return result, (time.perf_counter() - start) * 1000.0


# -- gate 1 ----------------------------------------------------------------

def gate_memory_exact_storm() -> dict:
    wall = time.perf_counter()
    rng = random.Random(20261210)
    files = make_files(rng, 700, lambda i: 8192 + rng.randrange(8192))
    store = VersionedStore("memory", initial=files)
    pinned = store.snapshot()
    stop = threading.Event()
    storm_reads = 0
    storm_lock = threading.Lock()
    storm_errors: list[str] = []
    old_problems: list[str] = []
    new_problems: list[str] = []

    migrator = Migrator(store, workers=8)
    thread = migrator.migrate_async()

    def storm(worker: int) -> None:
        nonlocal storm_reads
        local = random.Random(worker)
        paths = list(files)
        while not stop.is_set():
            path = local.choice(paths)
            try:
                if local.random() < 0.5:
                    got = pinned.read(path)
                    if got != files[path]:
                        with storm_lock:
                            old_problems.append(f"{path}: pinned view mismatch")
                else:
                    with store.snapshot() as snap:
                        got = snap.read(path)
                    if got != files[path]:
                        with storm_lock:
                            new_problems.append(f"{path}: latest view mismatch")
                with storm_lock:
                    storm_reads += 1
            except Exception as exc:  # noqa: BLE001
                with storm_lock:
                    storm_errors.append(f"{path}: {type(exc).__name__}: {exc}")

    workers = [threading.Thread(target=storm, args=(w,)) for w in range(8)]
    for w in workers:
        w.start()
    thread.join()
    stop.set()
    for w in workers:
        w.join()
    report = migrator.report
    pinned.close()
    passed = (
        report.ok and report.omit_count == 0 and report.duplicate_count == 0
        and report.mismatch_count == 0 and not storm_errors
        and not old_problems and not new_problems
    )
    return {
        "name": "memory_exact_zero_omit_dup_and_pinned_storm",
        "passed": passed,
        "detail": (
            f"files={report.total_files} bytes={report.source_bytes} "
            f"storm_reads={storm_reads} omit={report.omit_count} "
            f"dup={report.duplicate_count} mismatch={report.mismatch_count} "
            f"storm_errors={len(storm_errors)} "
            f"old_view_problems={len(old_problems)} "
            f"new_view_problems={len(new_problems)}"
        ),
        "metrics": {
            "report": report.to_dict(),
            "storm_reads": storm_reads,
            "storm_errors": storm_errors[:10],
            "old_view_problems": old_problems[:10],
            "new_view_problems": new_problems[:10],
            "memory_bytes": report.source_bytes,
            "gate_wall_s": time.perf_counter() - wall,
        },
    }


# -- gate 5 ----------------------------------------------------------------

def _inode_set(directory: Path) -> set[int]:
    return {p.stat().st_ino for p in directory.rglob("*") if p.is_file()}


def _block_bytes(directory: Path, inodes: set[int] | None = None,
                 shared: bool = False) -> int:
    total = 0
    for p in directory.rglob("*"):
        if not p.is_file():
            continue
        st = p.stat()
        is_shared = inodes is not None and st.st_ino in inodes
        if is_shared == shared:
            total += st.st_blocks * 512
    return total


def gate_fs_tree_migration() -> dict:
    wall = time.perf_counter()
    rng = random.Random(31)
    files = make_files(rng, 80, lambda i: 49152 + rng.randrange(40960))
    with tempfile.TemporaryDirectory(prefix="roam-gate5-") as tmp:
        store = VersionedStore("fs", root=Path(tmp) / "store", initial=files)
        pinned = store.snapshot()
        source_dir = store.root / "gens" / "gen-0000"
        source_inodes = _inode_set(source_dir)
        source_bytes = sum(len(b) for b in files.values())
        report = Migrator(store, mode="auto", workers=8).migrate()

        new_problems: list[str] = []
        old_problems: list[str] = []
        for path, blob in files.items():
            if store.read(path) != blob:
                new_problems.append(f"{path}: target tree mismatch")
            if pinned.read(path) != blob:
                old_problems.append(f"{path}: source tree changed")

        samples: list[float] = []
        lock = threading.Lock()
        errors: list[str] = []
        paths = list(files)

        def reader(worker: int) -> None:
            local = random.Random(5000 + worker)
            for _ in range(80):
                path = local.choice(paths)
                try:
                    _, elapsed = timed_ms(lambda: store.read(path))
                    with lock:
                        samples.append(elapsed)
                except Exception as exc:  # noqa: BLE001
                    with lock:
                        errors.append(f"{path}: {exc}")

        threads = [threading.Thread(target=reader, args=(w,)) for w in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        stats = percentile_stats(samples)

        target_dir = store.root / "gens" / report.target_generation
        new_blocks = _block_bytes(target_dir, source_inodes, shared=False)
        shared_blocks = _block_bytes(target_dir, source_inodes, shared=True)
        pinned.close()
    passed = (
        report.ok and not new_problems and not old_problems and not errors
        and stats["p99_ms"] <= P99_LIMIT_MS and new_blocks == 0
        and shared_blocks >= source_bytes
    )
    return {
        "name": "fs_tree_migration_exact_and_read_p99",
        "passed": passed,
        "detail": (
            f"files={report.total_files} source_bytes={source_bytes} "
            f"modes={report.mode_counts} new_view_problems={len(new_problems)} "
            f"old_tree_problems={len(old_problems)} fs_reads={stats['count']} "
            f"p99={stats['p99_ms']:.4f}ms (limit {P99_LIMIT_MS}ms) "
            f"errors={len(errors)}; target_new_blocks={new_blocks}B "
            f"shared_hardlink_blocks={shared_blocks}B"
        ),
        "metrics": {
            "report": report.to_dict(),
            "stats_ms": stats,
            "new_problems": new_problems[:10],
            "old_problems": old_problems[:10],
            "source_bytes": source_bytes,
            "target_new_allocated_blocks": new_blocks,
            "target_shared_hardlink_blocks": shared_blocks,
            "gate_wall_s": time.perf_counter() - wall,
        },
    }


# -- gate 6 ----------------------------------------------------------------

def gate_temp_space_overhead() -> dict:
    wall = time.perf_counter()
    rng = random.Random(41)
    files = make_files(rng, 300, lambda i: 8192)
    with tempfile.TemporaryDirectory(prefix="roam-gate6-") as tmp:
        store = VersionedStore("fs", root=Path(tmp) / "store", initial=files)
        source_inodes = _inode_set(store.root / "gens" / "gen-0000")
        source_bytes = sum(len(b) for b in files.values())
        report = Migrator(store, mode="auto", workers=8).migrate()

        accounted = report.temp_extra_bytes / source_bytes
        walk_extra = 0
        for p in store.root.rglob("*"):
            if not p.is_file():
                continue
            if p.stat().st_ino in source_inodes:
                continue  # shared with the source generation: no extra space
            walk_extra += p.stat().st_size
        walk_ratio = walk_extra / source_bytes
    passed = (
        report.ok
        and accounted <= TEMP_LIMIT_RATIO
        and walk_ratio <= TEMP_LIMIT_RATIO
    )
    return {
        "name": "temp_space_overhead_within_15pct",
        "passed": passed,
        "detail": (
            f"files={report.total_files} source_bytes={source_bytes} "
            f"accounted_temp_ratio={accounted:.4f} "
            f"disk_walk_temp_ratio={walk_ratio:.4f} (ceiling {TEMP_LIMIT_RATIO}); "
            f"ledger={report.ledger_bytes}B manifest={report.manifest_bytes}B "
            f"modes={report.mode_counts}"
        ),
        "metrics": {
            "accounted_ratio": accounted,
            "disk_walk_ratio": walk_ratio,
            "limit_ratio": TEMP_LIMIT_RATIO,
            "source_bytes": source_bytes,
            "temp_extra_bytes": report.temp_extra_bytes,
            "walk_extra_bytes": walk_extra,
            "report": report.to_dict(),
            "gate_wall_s": time.perf_counter() - wall,
        },
    }


# -- gate 7 ----------------------------------------------------------------

def gate_migration_throughput() -> dict:
    wall = time.perf_counter()
    rng = random.Random(51)
    files = make_files(rng, 200, lambda i: 1 << 20)  # 200 x 1 MiB
    source_bytes = sum(len(b) for b in files.values())
    with tempfile.TemporaryDirectory(prefix="roam-gate7-") as tmp:
        store = VersionedStore("fs", root=Path(tmp) / "store", initial=files)
        source_dir = store.root / "gens" / "gen-0000"

        rounds: list[float] = []
        for _ in range(2):
            dest = Path(tmp) / "baseline"
            shutil.rmtree(dest, ignore_errors=True)
            start = time.perf_counter()
            for src in source_dir.rglob("*"):
                if src.is_file():
                    target = dest / src.relative_to(source_dir)
                    target.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copyfile(src, target)
            rounds.append(time.perf_counter() - start)
        baseline_s = min(rounds)

        # Symmetric noise rejection: roam also gets best-of-2 rounds.
        roam_reports = [
            Migrator(store, mode="copy", workers=16).migrate()
            for _ in range(2)
        ]
        report = min(roam_reports, key=lambda r: r.transfer_s)
        ratio = baseline_s / report.transfer_s if report.transfer_s > 0 else 0.0
        baseline_bps = source_bytes / baseline_s
        roam_bps = source_bytes / report.transfer_s
    passed = report.ok and ratio >= THROUGHPUT_FLOOR
    mib = 1024 * 1024
    return {
        "name": "migration_throughput_at_least_60pct_baseline",
        "passed": passed,
        "detail": (
            f"bytes={source_bytes} files={report.total_files} "
            f"baseline_min={baseline_s:.3f}s rounds={[round(r, 3) for r in rounds]} "
            f"({baseline_bps / mib:.1f} MiB/s) "
            f"roam_verified={report.transfer_s:.3f}s ({roam_bps / mib:.1f} MiB/s) "
            f"ratio={ratio:.3f} (floor {THROUGHPUT_FLOOR})"
        ),
        "metrics": {
            "source_bytes": source_bytes,
            "baseline_s": baseline_s,
            "baseline_rounds_s": rounds,
            "roam_transfer_s": report.transfer_s,
            "roam_rounds_s": [r.transfer_s for r in roam_reports],
            "throughput_ratio": ratio,
            "floor_ratio": THROUGHPUT_FLOOR,
            "baseline_mib_s": baseline_bps / mib,
            "roam_mib_s": roam_bps / mib,
            "report": report.to_dict(),
            "gate_wall_s": time.perf_counter() - wall,
        },
    }


# -- gate 8 ----------------------------------------------------------------

def gate_snapshots_never_blocked() -> dict:
    wall = time.perf_counter()
    rng = random.Random(61)
    files = make_files(rng, 300, lambda i: 256)
    store = VersionedStore("memory", initial=files)
    gate = threading.Event()  # cleared: transfer workers park before each file
    migrator = Migrator(store, workers=8, transfer_gate=gate)
    thread = migrator.migrate_async()
    time.sleep(0.05)  # let every worker reach the gate

    samples: list[float] = []
    gen_ids: set[str] = set()
    snapshots = []
    for _ in range(100):
        snap, elapsed = timed_ms(store.snapshot)
        samples.append(elapsed)
        gen_ids.add(snap.gen_id)
        snapshots.append(snap)
    for snap in snapshots:
        snap.close()
    stats = percentile_stats(samples)
    gate.set()
    thread.join()
    report = migrator.report
    passed = (
        stats["p99_ms"] <= SNAPSHOT_CREATE_LIMIT_MS
        and gen_ids == {"gen-0000"}
        and report.ok
    )
    return {
        "name": "new_snapshots_never_blocked_by_migration",
        "passed": passed,
        "detail": (
            f"created={stats['count']} snapshots while transfer workers blocked; "
            f"gen_views={sorted(gen_ids)} create_p50={stats['p50_ms']:.4f}ms "
            f"p99={stats['p99_ms']:.4f}ms (limit {SNAPSHOT_CREATE_LIMIT_MS}ms) "
            f"max={stats['max_ms']:.4f}ms; migration after release ok={report.ok}"
        ),
        "metrics": {
            "create_stats_ms": stats,
            "limit_ms": SNAPSHOT_CREATE_LIMIT_MS,
            "generation_ids": sorted(gen_ids),
            "report": report.to_dict(),
            "gate_wall_s": time.perf_counter() - wall,
        },
    }


# -- gate 2 ----------------------------------------------------------------

def gate_read_p99() -> dict:
    wall = time.perf_counter()
    rng = random.Random(7)
    files = make_files(rng, 256, lambda i: 4096)
    store = VersionedStore("memory", initial=files)
    paths = list(files)
    samples: list[float] = []
    lock = threading.Lock()
    errors: list[str] = []

    def reader(worker: int) -> None:
        local = random.Random(1000 + worker)
        for _ in range(120):
            path = local.choice(paths)
            try:
                _, elapsed = timed_ms(lambda: store.read(path))
                with lock:
                    samples.append(elapsed)
            except Exception as exc:  # noqa: BLE001
                with lock:
                    errors.append(f"{path}: {exc}")

    threads = [threading.Thread(target=reader, args=(w,)) for w in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    stats = percentile_stats(samples)
    passed = stats["p99_ms"] <= P99_LIMIT_MS and not errors
    return {
        "name": "read_p99_within_100ms",
        "passed": passed,
        "detail": (
            f"samples={stats['count']} threads=8 p50={stats['p50_ms']:.4f}ms "
            f"p95={stats['p95_ms']:.4f}ms p99={stats['p99_ms']:.4f}ms "
            f"(limit {P99_LIMIT_MS}ms) max={stats['max_ms']:.4f}ms "
            f"errors={len(errors)}"
        ),
        "metrics": {
            "stats_ms": stats,
            "p99_limit_ms": P99_LIMIT_MS,
            "errors": errors[:10],
            "gate_wall_s": time.perf_counter() - wall,
        },
    }


# -- gate 3 ----------------------------------------------------------------

def gate_generation_switch() -> dict:
    wall = time.perf_counter()
    rng = random.Random(11)
    files = make_files(rng, 700, lambda i: 8192 + rng.randrange(8192))
    store = VersionedStore("memory", initial=files)
    start = time.perf_counter()
    report = Migrator(store, workers=8).migrate()
    e2e = time.perf_counter() - start
    passed = report.cutover_committed and e2e <= SWITCH_LIMIT_S
    return {
        "name": "generation_switch_within_15s",
        "passed": passed,
        "detail": (
            f"start->cutover_committed e2e={e2e:.4f}s (limit {SWITCH_LIMIT_S}s); "
            f"atomic swap phase={report.cutover_s * 1000:.4f}ms; "
            f"transfer={report.transfer_s:.4f}s; committed={report.cutover_committed}"
        ),
        "metrics": {
            "e2e_s": e2e,
            "cutover_s": report.cutover_s,
            "switch_limit_s": SWITCH_LIMIT_S,
            "gate_wall_s": time.perf_counter() - wall,
        },
    }


# -- gate 4 ----------------------------------------------------------------

def gate_multi_generation_chain() -> dict:
    wall = time.perf_counter()
    rng = random.Random(21)
    files = make_files(rng, 120, lambda i: 512)
    store = VersionedStore("memory", initial=files)
    long_lived = store.snapshot()
    first = Migrator(store, workers=4).migrate()
    second = Migrator(store, workers=4).migrate()
    old_problems: list[str] = []
    new_problems: list[str] = []
    if long_lived.gen_id != "gen-0000":
        old_problems.append(f"long-lived snapshot moved to {long_lived.gen_id}")
    for path, blob in files.items():
        if long_lived.read(path) != blob:
            old_problems.append(f"{path}: gen-0000 view changed")
        if store.read(path) != blob:
            new_problems.append(f"{path}: latest view mismatch")
    if store.current.gen_id != "gen-0002":
        new_problems.append(f"current generation is {store.current.gen_id}")
    long_lived.close()
    passed = (first.ok and second.ok and not old_problems and not new_problems)
    return {
        "name": "multi_generation_roam_chain",
        "passed": passed,
        "detail": (
            "chain gen-0000 -> gen-0001 -> gen-0002; long-lived snapshot "
            f"stayed on gen-0000 with {len(old_problems)} problems; "
            f"latest view problems={len(new_problems)}"
        ),
        "metrics": {
            "first": first.to_dict(),
            "second": second.to_dict(),
            "old_problems": old_problems[:10],
            "new_problems": new_problems[:10],
            "gate_wall_s": time.perf_counter() - wall,
        },
    }


# -- runner -----------------------------------------------------------------

def main() -> int:
    gates = [
        gate_memory_exact_storm,
        gate_read_p99,
        gate_generation_switch,
        gate_multi_generation_chain,
        gate_fs_tree_migration,
        gate_temp_space_overhead,
        gate_migration_throughput,
        gate_snapshots_never_blocked,
    ]
    checks = []
    for gate in gates:
        result = gate()
        checks.append(result)
        mark = "PASS" if result["passed"] else "FAIL"
        print(f"[{mark}] {result['name']}: {result['detail']}")
    passed = sum(1 for c in checks if c["passed"])
    summary = {
        "uid": "4-0082",
        "profile": "quick",
        "python": platform.python_version(),
        "cpus": os.cpu_count(),
        "generated_at_utc": datetime.now(timezone.utc).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        ),
        "gates_total": len(checks),
        "gates_passed": passed,
        "all_passed": passed == len(checks),
        "checks": checks,
    }
    ARTIFACTS.mkdir(exist_ok=True)
    out = ARTIFACTS / "benchmark-summary.json"
    out.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(f"\n{passed}/{len(checks)} gates passed -> {out}")
    return 0 if summary["all_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())


