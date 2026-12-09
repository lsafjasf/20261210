"""Command-line entry points for preflight and demo execution."""

from __future__ import annotations

import argparse
import json
from dataclasses import asdict
from typing import Any, Sequence

from .config import ManifestError, load_manifest
from .demo import run_demo
from .migration import MigrationOrchestrator, PreflightReport
from .models import MigrationLimits
from .runtime import Operation


class _PreflightStore:
    def execute(self, operation: Operation) -> object:
        raise RuntimeError("CLI preflight does not execute database operations")


def _finding(value: Any) -> dict[str, Any]:
    return {
        "code": value.code,
        "field": value.field,
        "severity": value.severity.value,
        "message": value.message,
    }


def _gate(value: Any) -> dict[str, Any]:
    return {
        "name": value.name,
        "status": value.status.value,
        "message": value.message,
        "details": dict(value.details),
    }


def preflight_payload(report: PreflightReport) -> dict[str, Any]:
    return {
        "ok": report.ok,
        "source": {
            "engine": report.source.identity.engine,
            "version": report.source.identity.version,
        },
        "target": {
            "engine": report.target.identity.engine,
            "version": report.target.identity.version,
        },
        "dataset": report.compatibility.dataset,
        "findings": [_finding(item) for item in report.compatibility.findings],
        "checks": [_gate(item) for item in report.checks],
        "blockers": report.blockers,
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="crossdb-migrate")
    subparsers = parser.add_subparsers(dest="command", required=True)

    preflight = subparsers.add_parser(
        "preflight", help="validate versions, field semantics, and budgets"
    )
    preflight.add_argument("--manifest", required=True, help="JSON manifest path")

    demo = subparsers.add_parser(
        "demo", help="run the complete in-memory migration lifecycle"
    )
    demo.add_argument("--reads", type=int, default=100)

    subparsers.add_parser("limits", help="print the approved hard limits")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    if args.command == "limits":
        print(json.dumps(asdict(MigrationLimits()), indent=2, ensure_ascii=False))
        return 0
    if args.command == "demo":
        result = run_demo(reads=args.reads)
        print(json.dumps(asdict(result), indent=2, ensure_ascii=False))
        return 0

    try:
        manifest = load_manifest(args.manifest)
        orchestrator = MigrationOrchestrator(
            registry=manifest.registry,
            source_identity=manifest.source,
            target_identity=manifest.target,
            source_store=_PreflightStore(),
            target_store=_PreflightStore(),
            limits=manifest.limits,
        )
        try:
            report = orchestrator.preflight(manifest.storage)
        finally:
            orchestrator.close()
        print(json.dumps(preflight_payload(report), indent=2, ensure_ascii=False))
        return 0 if report.ok else 2
    except (ManifestError, ValueError, LookupError) as exc:
        print(json.dumps({"ok": False, "error": str(exc)}, indent=2, ensure_ascii=False))
        return 2
