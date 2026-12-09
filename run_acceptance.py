#!/usr/bin/env python3
"""Run the cross-process generation-handoff acceptance scenario."""

from __future__ import annotations

import json
from pathlib import Path

from sharedstate.supervisor import run_acceptance


REPORT_PATH = Path("artifacts/handoff_report.json")


def main() -> int:
    report = run_acceptance("artifacts/acceptance-run")
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(f"status={report['status']}")
    for name, ok in report["checks"].items():
        print(f"  {'PASS' if ok else 'FAIL'} {name}")
    if report["failures"]:
        print("failures=" + ", ".join(report["failures"]))
    metrics = report["metrics"]
    print(
        "handoff_ms={max_handoff_ms} rollback_ms={rollback_ms} "
        "throughput_ratio={throughput_ratio} memory_delta_mb={max_worker_rss_delta_mb}".format(
            **metrics
        )
    )
    return 0 if report["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
