#!/usr/bin/env python3
"""Run the generation-migration acceptance scenario and write the report."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

from src.generation_migration.scenario import (
    Config,
    capacity_plan,
    run_migration,
    storage_report,
    verify,
)

SCHEMA = "uid4-0038-generation-migration/1"
REPORT_PATH = Path(__file__).parent / "artifacts" / "acceptance-report.json"


def _run_section(config: Config, result, verification, storage, plan) -> dict:
    return {
        "ok": verification["valid"]
        and plan["ok"]
        and result.ambiguity["ambiguous"]
        and result.old_query_hits == verification["source_records"]
        and result.new_query_hits == verification["source_records"],
        "config": {
            "entities": config.entities,
            "value_bytes": config.value_bytes,
            "overlap_ratio": config.overlap_ratio,
            "delta_count": config.delta_count,
            "new_source_keys": config.new_source_keys,
            "batch_size": config.batch_size,
            "replay_batches": config.replay_batches,
            "seed": config.seed,
            "production_entities": config.production_entities,
            "effective_rate_per_s": config.effective_rate_per_s,
            "delta_ratio": config.delta_ratio,
            "arbitration_rate_per_s": config.arbitration_rate_per_s,
            "extension_allowed": config.extension_allowed,
            "sla": {
                "migration_limit_s": config.sla.migration_limit_s,
                "extension_budget_s": config.sla.extension_budget_s,
                "mapping_convergence_limit_s": config.sla.mapping_convergence_limit_s,
                "max_storage_ratio": config.sla.max_storage_ratio,
                "extension_allowed": config.sla.extension_allowed,
            },
        },
        "verification": verification,
        "storage": storage,
        "capacity_plan": plan,
        "timings_seconds": {
            "backfill_processing_seconds": round(result.backfill_seconds, 6),
            "mapping_convergence_seconds": round(result.mapping_convergence_seconds, 6),
            "end_to_end_kernel_seconds": round(result.end_to_end_seconds, 6),
        },
        "counts": {
            "source_records": len(result.source),
            "target_records": len(result.target),
            "mapping_entries": len(result.mapper.forward),
            "native_target_records": int(config.entities * config.overlap_ratio),
            "collision_events_detected": result.mapper.collision_events,
            "collisions_resolved_without_overwrite": result.mapper.resolved_collisions,
            "mapper_audit_conflicts": result.mapper.audit_conflicts,
            "delta_updates": result.delta_counts["delta_updates"],
            "delta_new_source_keys": result.delta_counts["delta_new_source_keys"],
            "batch_size": config.batch_size,
            "replay_passes_per_batch": config.replay_batches,
            "invariant_problems": 0 if verification["valid"] else 1,
        },
        "query_stats": {
            "old_query_hits": result.old_query_hits,
            "new_query_hits": result.new_query_hits,
        },
        "ambiguity": result.ambiguity,
        "cutover": {
            "from_generation": "g1",
            "to_generation": "g2",
            "seconds": result.cutover_seconds,
            "pointer": "atomic generation router",
            "old_ids_remain_queryable": result.old_query_hits
            == verification["source_records"],
        },
        "repair_passes": 0,
        "errors": [],
    }


def build_report() -> dict:
    config = Config()
    result = run_migration(config)
    verification = verify(result)
    storage = storage_report(config, result)
    measured = result.mapping_convergence_seconds
    plan = capacity_plan(config, measured, storage["ratio"])
    extension_drill = capacity_plan(
        config, measured, storage["ratio"], worst_case_arbitration=True
    )
    base_only_drill = capacity_plan(
        config,
        measured,
        storage["ratio"],
        worst_case_arbitration=True,
        extension_allowed=False,
    )
    run = _run_section(config, result, verification, storage, plan)
    source_records = verification["source_records"]

    gates = {
        "parallel_old_new_query_complete": result.old_query_hits == source_records
        and result.new_query_hits == source_records,
        "final_mapping_unique": verification["duplicate_count"] == 0
        and not verification["reverse_broken_samples"],
        "silent_collision_overwrite_zero": verification["conflict_count"] == 0
        and verification["collision_events"] == verification["resolved_collisions"],
        "query_omission_zero": verification["omission_count"] == 0,
        "mapping_converges_within_5_seconds": plan["mapping_slo_ok"],
        "migration_schedule_within_30_minutes": plan["within_base_limit"],
        "optional_extension_within_10_minutes_zero_duplicates": extension_drill["ok"]
        and extension_drill["extension_used_seconds"] <= config.sla.extension_budget_s,
        "extra_storage_within_20_percent": storage["ok"],
        "ambiguous_raw_ids_fail_closed": result.ambiguity["ambiguous"],
    }

    return {
        "schema": SCHEMA,
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "all_gates_passed": all(gates.values()),
        "gates": gates,
        "run": run,
        "extension_drill": extension_drill,
        "base_only_extension_disabled_drill": base_only_drill,
        "notes": [
            "The kernel is an in-process reference for transactional KV deployment.",
            "The 30-minute plan uses the configured production throughput assumption.",
            "Storage bytes use compact bidirectional index encoding plus conservative overhead.",
        ],
    }


def main() -> int:
    report = build_report()
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text(json.dumps(report, indent=2) + "\n")
    print(f"all_gates_passed={report['all_gates_passed']}")
    for gate, passed in report["gates"].items():
        print(f"  {'PASS' if passed else 'FAIL'} {gate}")
    return 0 if report["all_gates_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
