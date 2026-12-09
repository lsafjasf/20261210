"""Cooperative recovery runner with checkpoint/resume semantics."""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .archive import Archive
from .errors import DPIsolError, RecoveryCancelled
from .format import PageHeader
from .planner import Plan
from .store import RecoveryStore


@dataclass
class RecoveryConfig:
    output_dir: str | Path
    cancel_after: int | None = None
    cancel_event: threading.Event | None = None
    resume: bool = True
    verify_existing: bool = True
    chunk_size: int = 1024 * 1024


@dataclass
class RecoveryResult:
    output_dir: Path
    entries: list[dict[str, Any]]
    report: dict[str, Any]
    decode_failures: list[dict[str, Any]] = field(default_factory=list)


class RecoveryRunner:
    def __init__(self, archive: Archive, plan: Plan, config: RecoveryConfig) -> None:
        self.archive = archive
        self.plan = plan
        self.config = config
        self.store = RecoveryStore(config.output_dir)
        self.completed: dict[str, str] = (
            self.store.load_checkpoint() if config.resume else {}
        )
        self.entries: list[dict[str, Any]] = []
        self.decode_failures: list[dict[str, Any]] = []
        self.resumed_count = 0
        self.recovered_this_run = 0

    def run(self) -> RecoveryResult:
        headers = {page.page_id: page for page in self.archive.scan()}
        try:
            for page in self.plan.eligible:
                self._raise_if_cancelled()
                entry = self._process_page(page, headers)
                if entry is not None:
                    self.entries.append(entry)

                if self.config.cancel_after is not None and (
                    self.recovered_this_run >= self.config.cancel_after
                ):
                    self._write_sidecars(cancelled=True, error="recovery was cancelled")
                    raise RecoveryCancelled("recovery was cancelled")

            self._write_sidecars(cancelled=False, error=None)
            if self.decode_failures:
                self.store.atomic_json(
                    self.store.complete_path,
                    {
                        "format": "dpiso-recovery-complete-v1",
                        "status": "completed_with_decode_failures",
                        "eligible_count": len(self.plan.eligible),
                        "decode_failure_count": len(self.decode_failures),
                    },
                )
            else:
                self.store.write_complete(len(self.plan.eligible))
            return RecoveryResult(
                output_dir=self.store.root,
                entries=self.entries,
                report=self._report(cancelled=False, error=None),
                decode_failures=self.decode_failures,
            )
        except RecoveryCancelled:
            self._write_sidecars(cancelled=True, error="recovery was cancelled")
            raise

    def _process_page(
        self, page: PageHeader, headers: dict[int, PageHeader]
    ) -> dict[str, Any] | None:
        page_key = str(page.page_id)
        final_path = self.store.page_path(page.page_id)

        if self.config.resume and page_key in self.completed and final_path.exists():
            if self.config.verify_existing:
                try:
                    size, digest = self.store.verify_existing_page(page)
                except (OSError, DPIsolError):
                    size, digest = 0, ""
            else:
                size = final_path.stat().st_size
                digest = self.completed.get(page_key, "")
            if digest and digest == page.logical_sha_hex and self.completed[page_key] == digest:
                self.resumed_count += 1
                return self._manifest_entry(page, size, digest)

        dependencies = {
            dependency_id: headers[dependency_id]
            for dependency_id in page.dependencies
            if dependency_id in headers
        }
        try:
            materialized = self.store.write_page_atomic(
                self.archive, page, dependencies, self.completed
            )
        except RecoveryCancelled:
            raise
        except (DPIsolError, OSError) as exc:
            self.decode_failures.append(
                {
                    "page_id": page.page_id,
                    "role": page.role,
                    "status": "failed_decode",
                    "reason": str(exc),
                }
            )
            report = self.plan.reports[page.page_id]
            report.healthy = False
            report.status = "failed_decode"
            report.reason = str(exc)
            return None

        self.recovered_this_run += 1
        return self._manifest_entry(
            page, materialized.length, materialized.sha256.hex()
        )

    def _raise_if_cancelled(self) -> None:
        if self.config.cancel_event is not None and self.config.cancel_event.is_set():
            raise RecoveryCancelled("recovery was cancelled")

    @staticmethod
    def _manifest_entry(page: PageHeader, length: int, sha256: str) -> dict[str, Any]:
        return {
            "page_id": page.page_id,
            "file": f"pages/{page.page_id}.bin",
            "kind": page.kind,
            "role": page.role,
            "length": length,
            "sha256": sha256,
            "dependencies": list(page.dependencies),
        }

    def _report(self, *, cancelled: bool, error: str | None) -> dict[str, Any]:
        verification_errors = [
            failure for failure in self.decode_failures if "SHA-256" in failure["reason"]
        ]
        return {
            "output_dir": str(self.store.root),
            "cancelled": cancelled,
            "error": error,
            "eligible_count": len(self.plan.eligible),
            "written_count": len(self.entries),
            "resumed_count": self.resumed_count,
            "recovered_this_run": self.recovered_this_run,
            "checkpoint_pages": len(self.completed),
            "quarantined_count": len(self.plan.root_corrupt_ids),
            "dependency_affected_count": len(self.plan.dependency_affected_ids),
            "decode_failures": self.decode_failures,
            "verification_errors": verification_errors,
        }

    def _write_sidecars(self, *, cancelled: bool, error: str | None) -> None:
        headers = {page.page_id: page for page in self.archive.scan()}
        self.store.write_manifest(self.entries, str(self.archive.path))
        self.store.write_quarantine(self.plan, self.decode_failures, headers)
        self.store.write_report(self._report(cancelled=cancelled, error=error))
