"""Command handlers used by ``python -m dpisol``."""

from __future__ import annotations

import json
import os
import shutil
import sys
import tempfile
from pathlib import Path
from typing import Any

from .archive import Archive
from .codec import materialize_logical_page
from .errors import LogicalVerificationError, RecoveryCancelled
from .planner import IsolationPlanner
from .runner import RecoveryConfig, RecoveryRunner


def _json_dump(payload: Any, path: Path | None = None) -> None:
    text = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=False) + "\n"
    if path is not None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
    else:
        sys.stdout.write(text)


def _page_record(report: Any) -> dict[str, Any]:
    return {
        "page_id": report.page_id,
        "role": report.role,
        "kind": report.kind,
        "status": report.status,
        "reason": report.reason,
        "healthy": report.healthy,
        "header_valid": report.header_valid,
        "payload_crc_ok": report.payload_crc_ok,
        "logical_sha256": report.logical_sha256,
        "verified_bytes": report.verified_bytes,
        "blocked_by": report.blocked_by,
        "root_corruption_ids": report.root_corruption_ids,
        "dependencies": report.dependencies,
    }


def cmd_inspect(args: Any) -> int:
    with Archive(args.archive, chunk_size=args.chunk_size) as archive:
        pages = archive.scan()
        reports = None
        if args.verify_crc:
            plan = IsolationPlanner(archive).plan()
            reports = plan.reports

        if args.json:
            payload = []
            for page in pages:
                item = {
                    "page_id": page.page_id,
                    "kind": page.kind,
                    "role": page.role,
                    "offset": page.offset,
                    "header_offset": page.offset,
                    "payload_offset": page.payload_offset,
                    "payload_len": page.payload_len,
                    "header_crc_valid": page.header_crc_valid,
                    "payload_crc": page.payload_crc,
                    "logical_sha256": page.logical_sha_hex,
                    "dependencies": list(page.dependencies),
                }
                if reports is not None:
                    item["payload_crc_ok"] = reports[page.page_id].payload_crc_ok
                    item["status"] = reports[page.page_id].status
                payload.append(item)
            _json_dump({"archive": str(args.archive), "pages": payload})
            return 0

        print(f"archive: {args.archive}")
        print(f"pages: {len(pages)}")
        for page in pages:
            crc = ""
            if reports is not None:
                crc = f" crc_ok={reports[page.page_id].payload_crc_ok}"
            print(
                f"  id={page.page_id:5d} kind={page.kind} role={page.role:<10} "
                f"offset={page.offset:9d} len={page.payload_len:9d} "
                f"header_crc={'ok' if page.header_crc_valid else 'BAD'}{crc}"
                f" deps={list(page.dependencies)}"
            )
        return 0


def _verify_eligible_logical(archive: Archive, plan: Any) -> list[dict[str, Any]]:
    headers = {page.page_id: page for page in archive.scan()}
    verified = []
    with open(os.devnull, "wb") as sink:
        for page in plan.eligible:
            dependencies = {
                dependency_id: headers[dependency_id]
                for dependency_id in page.dependencies
                if dependency_id in headers
            }
            result = materialize_logical_page(archive, page, dependencies, sink)
            if result.sha256 != page.logical_sha256:
                raise LogicalVerificationError(
                    f"page {page.page_id} logical SHA-256 mismatch during evaluation"
                )
            report = plan.reports[page.page_id]
            report.logical_sha256 = page.logical_sha_hex
            report.verified_bytes = result.length
            verified.append(_page_record(report))
    return verified


def _compare_corruption_manifest(plan: Any, manifest_path: Path) -> dict[str, Any]:
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    expected_healthy = list(manifest.get("expected_healthy_ids", []))
    expected_failed = list(manifest.get("expected_failed_ids", []))
    actual_healthy = [page.page_id for page in plan.eligible]
    actual_failed = sorted(
        page_id for page_id, report in plan.reports.items() if not report.healthy
    )
    healthy_set = set(expected_healthy)
    failed_set = set(expected_failed)
    healthy_readable = sum(
        1
        for page_id in expected_healthy
        if plan.reports[page_id].healthy
        and plan.reports[page_id].logical_sha256 is not None
    )
    safe_failed = sum(1 for page_id in expected_failed if not plan.reports[page_id].healthy)
    healthy_mismatches = [
        {"page_id": page_id, "expected": "healthy", "actual": plan.reports[page_id].status}
        for page_id in expected_healthy
        if not plan.reports[page_id].healthy
    ]
    failed_mismatches = [
        {"page_id": page_id, "expected": "failed", "actual": plan.reports[page_id].status}
        for page_id in expected_failed
        if plan.reports[page_id].healthy
    ]
    unexpected_successes = [page_id for page_id in actual_healthy if page_id not in healthy_set]
    unexpected_failures = [page_id for page_id in actual_failed if page_id not in failed_set]
    passes = (
        healthy_mismatches == []
        and failed_mismatches == []
        and unexpected_successes == []
        and unexpected_failures == []
        and healthy_readable == len(expected_healthy)
        and safe_failed == len(expected_failed)
    )
    return {
        "expected_healthy_count": len(expected_healthy),
        "healthy_readable": healthy_readable,
        "healthy_read_rate": healthy_readable / len(expected_healthy) if expected_healthy else 1.0,
        "healthy_mismatches": healthy_mismatches,
        "unexpected_successes": unexpected_successes,
        "expected_failed_count": len(expected_failed),
        "safe_failed": safe_failed,
        "failed_mismatches": failed_mismatches,
        "unexpected_failures": unexpected_failures,
        "passes": passes,
    }


def cmd_evaluate(args: Any) -> int:
    report_path = args.report or args.output
    with Archive(args.archive, chunk_size=args.chunk_size) as archive:
        plan = IsolationPlanner(archive).plan()
        _verify_eligible_logical(archive, plan)
        pages = [_page_record(plan.reports[page.page_id]) for page in archive.scan()]
        comparison = (
            _compare_corruption_manifest(plan, args.corruption_manifest)
            if args.corruption_manifest is not None
            else None
        )
        payload: dict[str, Any] = {
            "ok": True,
            "archive": str(args.archive),
            "summary": plan.summary(),
            "healthy_read_rate": len(plan.eligible) / len(plan.reports),
            "pages": pages,
            "corruption_comparison": comparison,
        }
        if comparison is not None:
            payload["ok"] = comparison["passes"] and not any(
                report.status == "failed_decode" for report in plan.reports.values()
            )
        _json_dump(payload, report_path)
        if report_path is None:
            print(
                f"evaluation: healthy={len(plan.eligible)}/{len(plan.reports)} "
                f"comparison_pass={payload['ok']}"
            )
        else:
            print(f"wrote evaluation report: {report_path}")
        return 0 if payload["ok"] else 3


def cmd_recover(args: Any) -> int:
    with Archive(args.archive, chunk_size=args.chunk_size) as archive:
        plan = IsolationPlanner(archive).plan()
        config = RecoveryConfig(
            output_dir=args.output,
            cancel_after=args.cancel_after,
            resume=not args.no_resume,
            verify_existing=not args.no_verify_existing,
            chunk_size=args.chunk_size,
        )
        runner = RecoveryRunner(archive, plan, config)
        try:
            result = runner.run()
        except RecoveryCancelled as exc:
            if args.report is not None:
                shutil.copyfile(runner.store.report_path, args.report)
            print(
                f"recovery cancelled after {runner.recovered_this_run} pages: {exc}; "
                f"checkpoint={runner.store.checkpoint_path}",
                file=sys.stderr,
            )
            return 0

        if args.report is not None:
            _json_dump(result.report, args.report)
        else:
            _json_dump(result.report)
        return 0 if not result.decode_failures else 3


def cmd_read(args: Any) -> int:
    with Archive(args.archive, chunk_size=args.chunk_size) as archive:
        plan = IsolationPlanner(archive).plan()
        report = plan.reports.get(args.page_id)
        if report is None:
            print(f"error: page {args.page_id} is not indexed", file=sys.stderr)
            return 2
        if not report.healthy:
            print(
                f"error: page {args.page_id} is unsafe and emits zero bytes: "
                f"{report.status}: {report.reason}",
                file=sys.stderr,
            )
            return 2

        headers = {page.page_id: page for page in archive.scan()}
        page = headers[args.page_id]
        dependencies = {
            dependency_id: headers[dependency_id]
            for dependency_id in page.dependencies
            if dependency_id in headers
        }
        spool_directory = archive.path.parent or Path(".")
        descriptor, temporary_name = tempfile.mkstemp(
            prefix=f".dpiso-read-{args.page_id}-", dir=str(spool_directory)
        )
        os.close(descriptor)
        temporary_path = Path(temporary_name)
        try:
            with temporary_path.open("wb") as sink:
                materialized = materialize_logical_page(archive, page, dependencies, sink)
            if materialized.sha256 != page.logical_sha256:
                raise LogicalVerificationError(
                    f"page {page.page_id} logical SHA-256 mismatch"
                )

            if args.output is not None:
                args.output.parent.mkdir(parents=True, exist_ok=True)
                os.replace(temporary_path, args.output)
                print(f"wrote verified page {args.page_id} ({materialized.length} bytes) to {args.output}")
            else:
                with temporary_path.open("rb") as source:
                    shutil.copyfileobj(source, sys.stdout.buffer, length=args.chunk_size)
        finally:
            try:
                temporary_path.unlink()
            except FileNotFoundError:
                pass
        return 0
