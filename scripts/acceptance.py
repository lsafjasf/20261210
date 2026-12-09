"""验收驱动：校验树局部隔离端到端场景。

场景覆盖：多坏块注入、旧策略整树失败复现、并发健康读取风暴、
并发损坏探测、带瞬时故障的退避重试修复、修复后复检与全对象可读、
5 分钟恢复截止时间。运行结束写出与验收规范同构的 JSON 报告。
"""

from __future__ import annotations

import argparse
import json
import random
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from verificationtree import (  # noqa: E402
    CorruptBlockError,
    FaultInjector,
    IsolatedReader,
    LegacyWholeTreeError,
    LegacyWholeTreeReader,
    RepairManager,
    ReplicaRepairSource,
    TreeScanner,
    VerificationArchive,
)
from verificationtree.concurrency import (  # noqa: E402
    damaged_read_probe,
    healthy_read_storm,
)

DEFAULT_CONFIG = {
    "object_count": 6,
    "blocks_per_object": 4,
    "block_size": 256,
    "fault_count": 3,
    "max_faults_per_object": 2,
    "reader_threads": 4,
    "rounds_per_thread": 4,
    "reader_round_sleep_ms": 1.0,
    "probe_threads": 2,
    "probe_iterations": 4,
    "flaky_failures_per_block": 2,
    "repair_workers": 3,
    "repair_base_backoff_ms": 20.0,
    "repair_max_backoff_ms": 100.0,
    "deadline_ms": 300_000,
}


def build_objects(config: dict, seed: int) -> dict[str, list[bytes]]:
    rng = random.Random(seed * 1_000_003 + 7)
    objects: dict[str, list[bytes]] = {}
    for index in range(config["object_count"]):
        object_id = f"obj-s{seed}-{index:03d}"
        objects[object_id] = [
            rng.randbytes(config["block_size"])
            for _ in range(config["blocks_per_object"])
        ]
    return objects


def run_scenario(seed: int, config: dict) -> dict:
    scenario_started = time.monotonic()
    objects = build_objects(config, seed)
    archive = VerificationArchive.build(objects, config["block_size"])
    healthy_snapshot = {
        coordinate: archive.store.get(*coordinate)
        for coordinate in archive.store.coordinates()
    }

    faults = FaultInjector(archive, seed=seed).inject(
        config["fault_count"], config["max_faults_per_object"]
    )
    injected_coords = sorted(fault.coordinate for fault in faults)

    scanner = TreeScanner(archive)
    scan = scanner.scan()
    found_coords = sorted(scan.coordinates)
    expected = set(injected_coords)
    found = set(found_coords)
    true_positives = sorted(expected & found)
    false_positives = sorted(found - expected)
    false_negatives = sorted(expected - found)
    localization = {
        "expected_count": len(expected),
        "found_block_count": len(found),
        "true_positives": [list(coord) for coord in true_positives],
        "false_positives": [list(coord) for coord in false_positives],
        "false_negatives": [list(coord) for coord in false_negatives],
        "exact_match": found == expected,
        "precision": 1.0 if not false_positives else len(true_positives) / len(found),
        "recall": 1.0 if not false_negatives else len(true_positives) / len(expected),
        "accuracy": 1.0 if found == expected else 0.0,
        "non_root_cause_locations": [list(coord) for coord in false_positives],
    }

    damaged_objects = sorted(
        {fault.object_id for fault in faults}
    )
    healthy_objects = [
        object_id
        for object_id in archive.object_ids
        if object_id not in set(damaged_objects)
    ]
    reader = IsolatedReader(archive)

    legacy = LegacyWholeTreeReader(archive)
    legacy_attempts = 0
    legacy_succeeded = 0
    first_failure = None
    sample_failures: list[dict] = []
    for object_id in archive.object_ids:
        legacy_attempts += 1
        try:
            legacy.read_object(object_id)
            legacy_succeeded += 1
        except LegacyWholeTreeError as failure:
            if first_failure is None:
                corrupt = failure.first_failure
                first_failure = {
                    "object_id": corrupt.object_id,
                    "block_index": corrupt.block_index,
                    "kind": "corrupt_block",
                    "expected_hash": corrupt.expected_hash,
                    "actual_hash": corrupt.actual_hash,
                }
            if len(sample_failures) < 3:
                sample_failures.append(
                    {"object_id": object_id, "error": str(failure)}
                )
    legacy_section = {
        "attempts": legacy_attempts,
        "succeeded": legacy_succeeded,
        "success_rate": (
            legacy_succeeded / legacy_attempts if legacy_attempts else 1.0
        ),
        "first_failure": first_failure,
        "sample_failures": sample_failures,
    }

    storm = healthy_read_storm(
        reader,
        healthy_objects,
        threads=config["reader_threads"],
        rounds_per_thread=config["rounds_per_thread"],
        round_sleep_ms=config["reader_round_sleep_ms"],
    )
    probe = damaged_read_probe(
        reader,
        damaged_objects,
        threads=config["probe_threads"],
        iterations=config["probe_iterations"],
    )
    damaged_block_count = len(found_coords)

    flaky = {
        coordinate: config["flaky_failures_per_block"]
        for coordinate in found_coords
    }
    source = ReplicaRepairSource(healthy_snapshot, flaky)
    manager = RepairManager(
        archive,
        source,
        workers=config["repair_workers"],
        base_backoff_ms=config["repair_base_backoff_ms"],
        max_backoff_ms=config["repair_max_backoff_ms"],
        deadline_ms=config["deadline_ms"],
    )
    # 修复进行中并发读取健康对象：验证修复写/重试与隔离读互不连带。
    concurrent_holder: dict[str, object] = {}

    def run_concurrent_storm() -> None:
        concurrent_holder["result"] = healthy_read_storm(
            IsolatedReader(archive),
            healthy_objects,
            threads=config["reader_threads"] + 2,
            rounds_per_thread=config["rounds_per_thread"] * 2,
            round_sleep_ms=config["reader_round_sleep_ms"],
        )

    storm_thread = threading.Thread(target=run_concurrent_storm)
    storm_thread.start()
    repair_report = manager.repair(scan.locations)
    storm_thread.join()
    concurrent_storm = concurrent_holder["result"]

    post_scan = TreeScanner(archive).scan()
    verification_after = {
        "ok": post_scan.is_clean,
        "checked_at": repair_report.finished_at,
        "total_locations": len(post_scan.locations),
        "locations": [
            location.to_dict() for location in post_scan.locations
        ],
        "objects": {
            object_id: indices
            for object_id, indices in post_scan.objects().items()
        },
        "archive_locations": post_scan.coordinates,
    }
    post_match = {
        object_id: reader.read_object(object_id) == b"".join(blocks)
        for object_id, blocks in objects.items()
    }

    checks = {
        "localization_exact_100pct": localization["exact_match"],
        "healthy_read_success_100pct": (
            storm.success_rate == 1.0 and not storm.errors
            and concurrent_storm.success_rate == 1.0
            and not concurrent_storm.errors
        ),
        "legacy_whole_tree_collapse_reproduced": (
            legacy_succeeded == 0
            and first_failure is not None
        ),
        "multiple_bad_blocks_repaired": (
            repair_report.repaired_count == config["fault_count"]
        ),
        "repair_retry_path_exercised": (
            repair_report.total_retries
            == config["fault_count"]
            * config["flaky_failures_per_block"]
            and all(outcome.retries > 0 for outcome in repair_report.outcomes)
        ),
        "recovery_within_5_minutes": repair_report.within_deadline,
        "post_repair_verify_clean": post_scan.is_clean,
        "post_repair_all_objects_readable": all(post_match.values()),
        "concurrent_damaged_probe_no_collateral_error": (
            not probe.unexpected_errors
            and probe.corruption_observations
            == (
                damaged_block_count
                * config["probe_threads"]
                * config["probe_iterations"]
            )
            and set(tuple(coord) for coord in probe.corruption_coords_seen)
            == set(found_coords)
        ),
    }

    scenario = {
        "seed": seed,
        "passed": all(checks.values()),
        "checks": checks,
        "config": config,
        "object_count": len(objects),
        "healthy_object_count": len(healthy_objects),
        "damaged_object_count": len(damaged_objects),
        "injected_faults": [fault.to_dict() for fault in faults],
        "injected_coordinates": [list(coord) for coord in injected_coords],
        "localization": localization,
        "legacy_whole_tree": legacy_section,
        "healthy_read_storm": storm.to_dict(),
        "concurrent_healthy_storm_during_repair": concurrent_storm.to_dict(),
        "damaged_read_probe": probe.to_dict(),
        "recovery": {
            "started_at": repair_report.started_at,
            "finished_at": repair_report.finished_at,
            "elapsed_ms": round(repair_report.elapsed_ms, 3),
            "deadline_ms": float(config["deadline_ms"]),
            "within_5_minutes": repair_report.within_deadline,
            "locations_found": [
                location.to_dict() for location in scan.locations
            ],
            "outcomes": [outcome.to_dict() for outcome in repair_report.outcomes],
            "repaired_count": repair_report.repaired_count,
            "failed_count": repair_report.failed_count,
            "total_attempts": repair_report.total_attempts,
            "total_retries": repair_report.total_retries,
            "clean_after": post_scan.is_clean,
            "verification_after": verification_after,
            "source_stats": repair_report.source_stats,
            "success": repair_report.success,
        },
        "post_repair_all_match": all(post_match.values()),
        "post_repair_match": post_match,
        "scenario_elapsed_ms": round(
            (time.monotonic() - scenario_started) * 1000, 3
        ),
    }
    return scenario


def build_report(seeds: list[int], config: dict) -> dict:
    scenarios = [run_scenario(seed, dict(config)) for seed in seeds]
    total_faults = sum(
        scenario["config"]["fault_count"] for scenario in scenarios
    )
    total_retries = sum(
        scenario["recovery"]["total_retries"] for scenario in scenarios
    )
    max_recovery = max(
        scenario["recovery"]["elapsed_ms"] for scenario in scenarios
    )
    total_attempts = sum(
        scenario["healthy_read_storm"]["attempts"]
        + scenario["concurrent_healthy_storm_during_repair"]["attempts"]
        for scenario in scenarios
    )
    total_healthy_failures = sum(
        scenario["healthy_read_storm"]["failed"]
        + scenario["concurrent_healthy_storm_during_repair"]["failed"]
        for scenario in scenarios
    )
    report = {
        "suite": "archive-verification-tree-local-isolation",
        "capability": "校验树局部隔离：对象/子树级校验、根因精确定位、并发隔离读、重试修复",
        "version": "1.0.0",
        "generated_at": time.strftime(
            "%Y-%m-%dT%H:%M:%S", time.gmtime()
        )
        + f".{int((time.time() % 1) * 1_000_000):06d}Z",
        "python": sys.version.split()[0],
        "seeds": seeds,
        "slo": {
            "healthy_object_read_success_rate": (
                1.0 if total_healthy_failures == 0 else 0.0
            ),
            "healthy_read_attempts": total_attempts,
            "corruption_localization_accuracy": (
                1.0
                if all(
                    scenario["localization"]["exact_match"]
                    for scenario in scenarios
                )
                else 0.0
            ),
            "localization_exact_scenarios": sum(
                1
                for scenario in scenarios
                if scenario["localization"]["exact_match"]
            ),
            "scenarios_total": len(scenarios),
            "max_recovery_elapsed_ms": round(max_recovery, 3),
            "recovery_deadline_ms": 300_000,
            "all_recovered_within_5_minutes": all(
                scenario["recovery"]["within_5_minutes"]
                and scenario["recovery"]["success"]
                for scenario in scenarios
            ),
        },
        "scenarios_run": len(scenarios),
        "scenarios_passed": sum(
            1 for scenario in scenarios if scenario["passed"]
        ),
        "total_bad_blocks_injected": total_faults,
        "total_repair_retries": total_retries,
        "passed": all(scenario["passed"] for scenario in scenarios),
        "scenarios": scenarios,
    }
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description="校验树局部隔离验收")
    parser.add_argument(
        "--seeds",
        type=int,
        nargs="+",
        default=[1],
        help="随机种子列表，每个种子对应一个验收场景",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=Path(__file__).resolve().parent.parent
        / "artifacts"
        / "acceptance-report.json",
    )
    args = parser.parse_args()
    report = build_report(args.seeds, DEFAULT_CONFIG)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(
        json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(json.dumps(report["slo"], ensure_ascii=False, indent=2))
    print(
        f"scenarios {report['scenarios_passed']}/{report['scenarios_run']} "
        f"passed={report['passed']} -> {args.output}"
    )
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
