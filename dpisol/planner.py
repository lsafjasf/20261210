"""Dependency-aware isolation planning."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Iterable

from .archive import Archive
from .format import (
    STATUS_DEPENDENCY_ISOLATION,
    STATUS_HEADER_CORRUPTION,
    STATUS_HEALTHY,
    STATUS_OWN_CORRUPTION,
    PageHeader,
)


@dataclass
class PageReport:
    page_id: int
    role: str
    kind: int
    healthy: bool
    status: str
    reason: str | None
    header_valid: bool | None
    payload_crc_ok: bool | None
    logical_sha256: str | None = None
    verified_bytes: int = 0
    blocked_by: int | None = None
    root_corruption_ids: list[int] = field(default_factory=list)
    dependencies: list[int] = field(default_factory=list)

    def to_dict(self) -> dict:
        return asdict(self)


@dataclass
class Plan:
    reports: dict[int, PageReport]
    eligible: list[PageHeader]
    root_corrupt_ids: list[int]
    dependency_affected_ids: list[int]

    @property
    def healthy_reports(self) -> list[PageReport]:
        return [self.reports[page.page_id] for page in self.eligible]

    def summary(self) -> dict:
        reasons: dict[str, int] = {}
        for report in self.reports.values():
            reasons[report.status] = reasons.get(report.status, 0) + 1
        return {
            "total_pages": len(self.reports),
            "healthy_count": len(self.eligible),
            "failed_count": len(self.reports) - len(self.eligible),
            "failure_reasons": reasons,
        }


class IsolationPlanner:
    """Classify pages and propagate corruption through dependency edges."""

    def __init__(self, archive: Archive) -> None:
        self.archive = archive

    def plan(self, *, verify_payload_crc: bool = True) -> Plan:
        pages = self.archive.scan()
        reports: dict[int, PageReport] = {}

        for page in pages:
            dependencies = list(page.dependencies)
            if not page.header_crc_valid:
                reports[page.page_id] = PageReport(
                    page_id=page.page_id,
                    role=page.role,
                    kind=page.kind,
                    healthy=False,
                    status=STATUS_HEADER_CORRUPTION,
                    reason="page header CRC mismatch",
                    header_valid=False,
                    payload_crc_ok=None,
                    dependencies=dependencies,
                )
                continue

            payload_crc_ok = self.archive.payload_crc_ok(page) if verify_payload_crc else None
            if payload_crc_ok is False:
                reports[page.page_id] = PageReport(
                    page_id=page.page_id,
                    role=page.role,
                    kind=page.kind,
                    healthy=False,
                    status=STATUS_OWN_CORRUPTION,
                    reason="payload CRC mismatch",
                    header_valid=True,
                    payload_crc_ok=False,
                    dependencies=dependencies,
                )
                continue

            reports[page.page_id] = PageReport(
                page_id=page.page_id,
                role=page.role,
                kind=page.kind,
                healthy=False,
                status=STATUS_HEALTHY,
                reason="planned",
                header_valid=True,
                payload_crc_ok=payload_crc_ok,
                dependencies=dependencies,
            )

        root_corrupt_ids = sorted(
            report.page_id
            for report in reports.values()
            if report.status in (STATUS_OWN_CORRUPTION, STATUS_HEADER_CORRUPTION)
        )
        root_set = set(root_corrupt_ids)
        unsafe = set(root_set)

        changed = True
        while changed:
            changed = False
            for page in pages:
                page_id = page.page_id
                if page_id in unsafe:
                    continue
                if any(dependency_id in unsafe for dependency_id in page.dependencies):
                    unsafe.add(page_id)
                    changed = True

        dependency_affected_ids: list[int] = []
        eligible: list[PageHeader] = []

        for page in pages:
            report = reports[page.page_id]
            if page.page_id in root_set:
                continue

            unsafe_dependencies = [
                dependency_id
                for dependency_id in page.dependencies
                if dependency_id in unsafe
            ]
            if unsafe_dependencies:
                blocked_by = unsafe_dependencies[0]
                root_ids = self._root_corruption_ids(page.page_id, pages, reports, root_set, set())
                blocker_report = reports[blocked_by]
                report.healthy = False
                report.status = STATUS_DEPENDENCY_ISOLATION
                report.reason = (
                    f"dependency page {blocked_by} is unsafe: {blocker_report.reason}"
                )
                report.blocked_by = blocked_by
                report.root_corruption_ids = root_ids
                dependency_affected_ids.append(page.page_id)
                continue

            report.healthy = True
            report.status = STATUS_HEALTHY
            report.reason = "verified" if not verify_payload_crc else "payload CRC verified"
            eligible.append(page)

        return Plan(
            reports=reports,
            eligible=eligible,
            root_corrupt_ids=root_corrupt_ids,
            dependency_affected_ids=sorted(dependency_affected_ids),
        )

    def _root_corruption_ids(
        self,
        page_id: int,
        pages: list[PageHeader],
        reports: dict[int, PageReport],
        root_set: set[int],
        seen: set[int],
    ) -> list[int]:
        if page_id in root_set:
            return [page_id]
        if page_id in seen:
            return []
        seen.add(page_id)
        page = next((candidate for candidate in pages if candidate.page_id == page_id), None)
        if page is None:
            return []

        roots: set[int] = set()
        for dependency_id in page.dependencies:
            if dependency_id in root_set:
                roots.add(dependency_id)
            elif dependency_id in reports and not reports[dependency_id].healthy:
                roots.update(
                    self._root_corruption_ids(
                        dependency_id, pages, reports, root_set, seen
                    )
                )
        return sorted(roots)


def expected_failure_ids(plan: Plan) -> set[int]:
    return {
        report.page_id
        for report in plan.reports.values()
        if not report.healthy
    }


def iter_healthy_pages(plan: Plan) -> Iterable[PageHeader]:
    return plan.eligible
