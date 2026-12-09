"""Strict, semantics-first schema preflight."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum

from .models import FieldSpec, SchemaSpec


class Severity(str, Enum):
    INFO = "info"
    WARNING = "warning"
    BLOCKER = "blocker"


@dataclass(frozen=True, slots=True)
class Finding:
    code: str
    field: str | None
    message: str
    severity: Severity

    @property
    def blocks_migration(self) -> bool:
        return self.severity is Severity.BLOCKER


@dataclass(frozen=True, slots=True)
class CompatibilityReport:
    dataset: str
    findings: tuple[Finding, ...]

    @property
    def blockers(self) -> tuple[Finding, ...]:
        return tuple(item for item in self.findings if item.blocks_migration)

    @property
    def ok(self) -> bool:
        return not self.blockers

    def summary(self) -> str:
        counts = {level: 0 for level in Severity}
        for finding in self.findings:
            counts[finding.severity] += 1
        return (
            f"{self.dataset}: ok={self.ok} blockers={counts[Severity.BLOCKER]} "
            f"warnings={counts[Severity.WARNING]} info={counts[Severity.INFO]}"
        )


def _find(
    code: str,
    field: str | None,
    message: str,
    severity: Severity = Severity.BLOCKER,
) -> Finding:
    return Finding(code=code, field=field, message=message, severity=severity)


def _enum_findings(source: FieldSpec, target: FieldSpec) -> list[Finding]:
    findings: list[Finding] = []
    source_codes = dict(source.enum_codes)
    target_codes = dict(target.enum_codes)
    for code, label in source_codes.items():
        if code not in target_codes:
            findings.append(
                _find(
                    "enum_code_removed",
                    source.name,
                    f"enum code {code} ({label!r}) is absent from the target",
                )
            )
        elif target_codes[code] != label:
            findings.append(
                _find(
                    "enum_label_changed",
                    source.name,
                    f"enum code {code} changes label {label!r} -> {target_codes[code]!r}",
                )
            )
    for code, label in target_codes.items():
        if code not in source_codes:
            findings.append(
                _find(
                    "enum_code_added",
                    source.name,
                    f"target adds enum code {code} ({label!r})",
                    Severity.INFO,
                )
            )
    return findings


def _precision_findings(source: FieldSpec, target: FieldSpec) -> list[Finding]:
    findings: list[Finding] = []
    logical_type = source.logical_type

    if logical_type == "integer":
        source_width = source.bit_width or 0
        target_width = target.bit_width or 0
        if target_width < source_width:
            findings.append(
                _find(
                    "integer_width_narrowed",
                    source.name,
                    f"integer width {source_width} -> {target_width} can truncate values",
                )
            )
        elif target_width > source_width:
            findings.append(
                _find(
                    "integer_width_widened",
                    source.name,
                    f"integer width {source_width} -> {target_width}",
                    Severity.INFO,
                )
            )

    if logical_type == "decimal":
        source_scale = source.scale or 0
        target_scale = target.scale or 0
        source_precision = source.precision or 0
        target_precision = target.precision or 0
        if target_scale < source_scale:
            findings.append(
                _find(
                    "decimal_scale_narrowed",
                    source.name,
                    f"decimal scale {source_scale} -> {target_scale} can round values",
                )
            )
        elif (
            source_scale > target_scale
            or source_precision - source_scale > target_precision - target_scale
        ):
            findings.append(
                _find(
                    "decimal_capacity_narrowed",
                    source.name,
                    f"decimal({source_precision},{source_scale}) cannot fit in "
                    f"decimal({target_precision},{target_scale})",
                )
            )

    if logical_type == "string":
        source_length = source.char_length
        target_length = target.char_length
        if source_length is not None and target_length is not None:
            if target_length < source_length:
                findings.append(
                    _find(
                        "string_length_narrowed",
                        source.name,
                        f"string length {source_length} -> {target_length} can truncate values",
                    )
                )
            elif target_length > source_length:
                findings.append(
                    _find(
                        "string_length_widened",
                        source.name,
                        f"string length {source_length} -> {target_length}",
                        Severity.INFO,
                    )
                )
        elif source_length is None and target_length is not None:
            findings.append(
                _find(
                    "unbounded_string_bounded",
                    source.name,
                    "unbounded source string becomes bounded in the target",
                )
            )
    return findings


def compare_field(source: FieldSpec, target: FieldSpec) -> list[Finding]:
    findings: list[Finding] = []
    if source.logical_type != target.logical_type:
        findings.append(
            _find(
                "logical_type_changed",
                source.name,
                f"logical type {source.logical_type!r} -> {target.logical_type!r}",
            )
        )
        return findings

    if source.nullable and not target.nullable:
        findings.append(
            _find(
                "nullability_tightened",
                source.name,
                "source permits NULL but target does not",
            )
        )
    elif not source.nullable and target.nullable:
        findings.append(
            _find(
                "nullability_relaxed",
                source.name,
                "target permits NULL where source did not",
                Severity.WARNING,
            )
        )

    if source.unit != target.unit:
        findings.append(
            _find(
                "unit_changed",
                source.name,
                f"unit {source.unit!r} -> {target.unit!r}",
            )
        )
    if source.encoding != target.encoding:
        findings.append(
            _find(
                "encoding_changed",
                source.name,
                f"encoding {source.encoding!r} -> {target.encoding!r}",
            )
        )
    if source.timezone != target.timezone:
        findings.append(
            _find(
                "timezone_changed",
                source.name,
                f"timezone {source.timezone!r} -> {target.timezone!r}",
            )
        )
    if source.signed != target.signed:
        findings.append(
            _find(
                "signedness_changed",
                source.name,
                f"integer signedness {source.signed!r} -> {target.signed!r}",
            )
        )
    if source.collation != target.collation:
        findings.append(
            _find(
                "collation_changed",
                source.name,
                f"collation {source.collation!r} -> {target.collation!r}",
            )
        )
    if source.has_default != target.has_default:
        findings.append(
            _find(
                "default_presence_changed",
                source.name,
                "field default presence differs",
            )
        )
    elif source.has_default and source.default != target.default:
        findings.append(
            _find(
                "default_changed",
                source.name,
                f"default {source.default!r} -> {target.default!r}",
            )
        )
    if source.enum_codes != target.enum_codes:
        findings.extend(_enum_findings(source, target))
    findings.extend(_precision_findings(source, target))
    return findings


def check_compatibility(
    source: SchemaSpec, target: SchemaSpec
) -> CompatibilityReport:
    """Compare every field by explicit semantics; ambiguity is never accepted."""

    findings: list[Finding] = []
    if source.dataset != target.dataset:
        findings.append(
            _find(
                "dataset_changed",
                None,
                f"dataset {source.dataset!r} -> {target.dataset!r}",
            )
        )

    source_fields = source.by_name
    target_fields = target.by_name
    for name in sorted(source_fields.keys() - target_fields.keys()):
        findings.append(
            _find("field_removed", name, "source field is missing from target")
        )
    for name in sorted(target_fields.keys() - source_fields.keys()):
        findings.append(
            _find(
                "field_added",
                name,
                "target field has no declared source mapping",
            )
        )
    for name in sorted(source_fields.keys() & target_fields.keys()):
        findings.extend(compare_field(source_fields[name], target_fields[name]))
    return CompatibilityReport(dataset=source.dataset, findings=tuple(findings))
