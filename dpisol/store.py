"""Atomic output, checkpoint, quarantine and report storage."""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
from pathlib import Path
from typing import Any, Mapping

from .codec import MaterializedPage, materialize_logical_page
from .errors import CheckpointError, LogicalVerificationError
from .format import PageHeader
from .planner import Plan

CHECKPOINT_FORMAT = "dpiso-recovery-checkpoint-v1"
MANIFEST_FORMAT = "dict-page-isolation-recovered-v1"


class RecoveryStore:
    def __init__(self, output_directory: str | os.PathLike[str]) -> None:
        self.root = Path(output_directory)
        self.pages_dir = self.root / "pages"
        self.pages_dir.mkdir(parents=True, exist_ok=True)

    @property
    def checkpoint_path(self) -> Path:
        return self.root / "recovery-checkpoint.json"

    @property
    def manifest_path(self) -> Path:
        return self.root / "manifest.json"

    @property
    def quarantine_path(self) -> Path:
        return self.root / "quarantine.json"

    @property
    def report_path(self) -> Path:
        return self.root / "recovery-report.json"

    @property
    def complete_path(self) -> Path:
        return self.root / "recovery-complete.json"

    def page_path(self, page_id: int) -> Path:
        return self.pages_dir / f"{page_id}.bin"

    def atomic_json(self, path: Path, payload: Mapping[str, Any]) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        fd, temporary_name = tempfile.mkstemp(
            prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent)
        )
        temporary = Path(temporary_name)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(payload, handle, ensure_ascii=False, indent=2, sort_keys=False)
                handle.write("\n")
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary, path)
            self._fsync_directory(path.parent)
        except BaseException:
            try:
                temporary.unlink()
            except FileNotFoundError:
                pass
            raise

    @staticmethod
    def _fsync_directory(directory: Path) -> None:
        try:
            descriptor = os.open(directory, os.O_RDONLY)
        except OSError:
            return
        try:
            os.fsync(descriptor)
        except OSError:
            pass
        finally:
            os.close(descriptor)

    def load_checkpoint(self) -> dict[str, str]:
        if not self.checkpoint_path.exists():
            return {}
        try:
            data = json.loads(self.checkpoint_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise CheckpointError(f"cannot read checkpoint {self.checkpoint_path}: {exc}") from exc
        completed = data.get("completed", data) if isinstance(data, dict) else {}
        if not isinstance(completed, dict):
            raise CheckpointError("checkpoint.completed must be an object")
        return {str(page_id): str(digest) for page_id, digest in completed.items()}

    def save_checkpoint(self, completed: Mapping[str, str]) -> None:
        self.atomic_json(
            self.checkpoint_path,
            {"format": CHECKPOINT_FORMAT, "completed": dict(sorted(completed.items(), key=lambda item: int(item[0])))},
        )

    def write_page_atomic(
        self,
        archive: Any,
        page: PageHeader,
        dependencies: Mapping[int, PageHeader],
        completed: dict[str, str],
    ) -> MaterializedPage:
        final_path = self.page_path(page.page_id)
        fd, temporary_name = tempfile.mkstemp(
            prefix=f".{page.page_id}.bin.", suffix=".tmp", dir=str(self.pages_dir)
        )
        temporary_path = Path(temporary_name)
        try:
            with os.fdopen(fd, "wb") as output:
                materialized = materialize_logical_page(archive, page, dependencies, output)
                output.flush()
                os.fsync(output.fileno())

            if materialized.sha256 != page.logical_sha256:
                raise LogicalVerificationError(
                    f"page {page.page_id} logical SHA-256 mismatch: "
                    f"expected {page.logical_sha_hex}, got {materialized.sha256.hex()}"
                )
            os.replace(temporary_path, final_path)
            self._fsync_directory(self.pages_dir)
        except BaseException:
            try:
                temporary_path.unlink()
            except FileNotFoundError:
                pass
            raise

        completed[str(page.page_id)] = materialized.sha256.hex()
        self.save_checkpoint(completed)
        return materialized

    def verify_existing_page(self, page: PageHeader) -> tuple[int, str]:
        path = self.page_path(page.page_id)
        digest = hashlib.sha256()
        size = 0
        with path.open("rb") as handle:
            while True:
                chunk = handle.read(1024 * 1024)
                if not chunk:
                    break
                digest.update(chunk)
                size += len(chunk)
        actual = digest.hexdigest()
        if actual != page.logical_sha_hex:
            raise LogicalVerificationError(
                f"existing page {page.page_id} failed verification: expected "
                f"{page.logical_sha_hex}, got {actual}"
            )
        return size, actual

    def write_manifest(self, entries: list[dict[str, Any]], source_archive: str) -> None:
        payload = {
            "format": MANIFEST_FORMAT,
            "source_archive": source_archive,
            "pages": entries,
        }
        self.atomic_json(self.manifest_path, payload)

    def write_quarantine(
        self,
        plan: Plan,
        decode_failures: list[dict[str, Any]],
        headers: Mapping[int, PageHeader] | None = None,
    ) -> None:
        quarantined = []
        for page_id in plan.root_corrupt_ids:
            report = plan.reports[page_id]
            item = report.to_dict()
            if headers is not None and page_id in headers:
                header = headers[page_id]
                item.update(
                    {
                        "header_offset": header.offset,
                        "payload_offset": header.payload_offset,
                        "payload_len": header.payload_len,
                    }
                )
            quarantined.append(item)

        dependency_affected = [
            plan.reports[page_id].to_dict() for page_id in plan.dependency_affected_ids
        ]
        self.atomic_json(
            self.quarantine_path,
            {
                "format": "dpiso-quarantine-v1",
                "quarantined_pages": quarantined,
                "dependency_affected_pages": dependency_affected,
                "decode_failures": decode_failures,
            },
        )

    def write_report(self, report: Mapping[str, Any]) -> None:
        self.atomic_json(self.report_path, dict(report))

    def write_complete(self, eligible_count: int) -> None:
        self.atomic_json(
            self.complete_path,
            {"format": "dpiso-recovery-complete-v1", "status": "complete", "eligible_count": eligible_count},
        )
