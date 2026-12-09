"""JSON manifest loading for preflight and deployment gates."""

from __future__ import annotations

import json
import math
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .models import (
    FieldSpec,
    MigrationLimits,
    SchemaSpec,
    StorageEstimate,
    VersionIdentity,
    VersionSpec,
)
from .versions import VersionRegistry, UnknownDatabaseVersion


class ManifestError(ValueError):
    pass


@dataclass(frozen=True, slots=True)
class Manifest:
    registry: VersionRegistry
    source: VersionIdentity
    target: VersionIdentity
    storage: StorageEstimate
    limits: MigrationLimits


def _mapping(value: Any, path: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ManifestError(f"{path} must be an object")
    return value


def _sequence(value: Any, path: str) -> list[Any]:
    if not isinstance(value, list):
        raise ManifestError(f"{path} must be an array")
    return value


def _optional_int(value: Any, path: str) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        raise ManifestError(f"{path} must be an integer or null")
    return value


def _optional_str(value: Any, path: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise ManifestError(f"{path} must be a string or null")
    return value


def _optional_bool(value: Any, path: str) -> bool | None:
    if value is None:
        return None
    if not isinstance(value, bool):
        raise ManifestError(f"{path} must be a boolean or null")
    return value


def _required_str(item: dict[str, Any], key: str, path: str) -> str:
    value = item.get(key)
    if not isinstance(value, str) or not value:
        raise ManifestError(f"{path}.{key} must be a non-empty string")
    return value


def _required_int(item: dict[str, Any], key: str, path: str) -> int:
    value = item.get(key)
    if isinstance(value, bool) or not isinstance(value, int):
        raise ManifestError(f"{path}.{key} must be an integer")
    return value


def _required_number(item: dict[str, Any], key: str, path: str) -> float:
    value = item.get(key)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ManifestError(f"{path}.{key} must be a number")
    if not math.isfinite(float(value)):
        raise ManifestError(f"{path}.{key} must be finite")
    return float(value)


def _field(raw: Any, path: str) -> FieldSpec:
    item = _mapping(raw, path)
    codes = item.get("enum_codes", [])
    enum_codes = []
    for index, raw_code in enumerate(_sequence(codes, f"{path}.enum_codes")):
        code = _mapping(raw_code, f"{path}.enum_codes[{index}]")
        raw_code_number = code.get("code")
        if isinstance(raw_code_number, bool) or not isinstance(
            raw_code_number, int
        ):
            raise ManifestError(f"{path}.enum_codes[{index}].code must be an integer")
        if not isinstance(code.get("label"), str):
            raise ManifestError(
                f"{path}.enum_codes[{index}].label must be a string"
            )
        enum_codes.append((raw_code_number, code["label"]))
    try:
        raw_nullable = item.get("nullable", False)
        if not isinstance(raw_nullable, bool):
            raise ManifestError(f"{path}.nullable must be a boolean")
        default_present = "default" in item
        raw_encoding = item.get("encoding", "native")
        if not isinstance(raw_encoding, str) or not raw_encoding:
            raise ManifestError(f"{path}.encoding must be a non-empty string")
        return FieldSpec(
            name=_required_str(item, "name", path),
            logical_type=_required_str(item, "logical_type", path),
            nullable=raw_nullable,
            unit=_optional_str(item.get("unit"), f"{path}.unit"),
            encoding=raw_encoding,
            enum_codes=tuple(enum_codes),
            precision=_optional_int(item.get("precision"), f"{path}.precision"),
            scale=_optional_int(item.get("scale"), f"{path}.scale"),
            char_length=_optional_int(
                item.get("char_length"), f"{path}.char_length"
            ),
            timezone=_optional_str(item.get("timezone"), f"{path}.timezone"),
            bit_width=_optional_int(item.get("bit_width"), f"{path}.bit_width"),
            signed=_optional_bool(item.get("signed"), f"{path}.signed"),
            collation=_optional_str(item.get("collation"), f"{path}.collation"),
            has_default=default_present,
            default=item.get("default") if default_present else None,
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise ManifestError(f"invalid {path}: {exc}") from exc


def _schema(raw: Any, path: str) -> SchemaSpec:
    item = _mapping(raw, path)
    fields = tuple(
        _field(field, f"{path}.fields[{index}]")
        for index, field in enumerate(_sequence(item.get("fields"), f"{path}.fields"))
    )
    try:
        return SchemaSpec(_required_str(item, "dataset", path), fields)
    except (KeyError, ValueError) as exc:
        raise ManifestError(f"invalid {path}: {exc}") from exc


def _version(raw: Any, path: str, default_schema: Any) -> VersionSpec:
    item = _mapping(raw, path)
    identity = VersionIdentity(
        _required_str(item, "engine", path),
        _required_str(item, "version", path),
    )
    raw_schema = item.get("schema", default_schema)
    raw_features = item.get("features", [])
    feature_values = _sequence(raw_features, f"{path}.features")
    if any(not isinstance(feature, str) or not feature for feature in feature_values):
        raise ManifestError(f"{path}.features must contain non-empty strings")
    features = frozenset(feature_values)
    return VersionSpec(
        identity=identity,
        schema=_schema(raw_schema, f"{path}.schema"),
        features=features,
    )


def _limits(raw: Any) -> MigrationLimits:
    if raw is None:
        return MigrationLimits()
    item = _mapping(raw, "limits")
    try:
        min_samples = item.get("min_shadow_samples", 100)
        if isinstance(min_samples, bool) or not isinstance(min_samples, int):
            raise ManifestError("limits.min_shadow_samples must be an integer")
        return MigrationLimits(
            cutover_timeout_s=_required_number(
                item, "cutover_timeout_s", "limits"
            )
            if "cutover_timeout_s" in item
            else 10.0,
            max_dual_write_extension_s=_required_number(
                item, "max_dual_write_extension_s", "limits"
            )
            if "max_dual_write_extension_s" in item
            else 300.0,
            max_extra_storage_ratio=_required_number(
                item, "max_extra_storage_ratio", "limits"
            )
            if "max_extra_storage_ratio" in item
            else 0.30,
            read_p99_limit_ms=_required_number(
                item, "read_p99_limit_ms", "limits"
            )
            if "read_p99_limit_ms" in item
            else 150.0,
            min_shadow_samples=min_samples,
        )
    except ValueError as exc:
        raise ManifestError(f"invalid limits: {exc}") from exc


def load_manifest(path: str | Path) -> Manifest:
    source_path = Path(path)
    try:
        raw = json.loads(source_path.read_text(encoding="utf-8"))
    except OSError as exc:
        raise ManifestError(f"cannot read {source_path}: {exc}") from exc
    except json.JSONDecodeError as exc:
        raise ManifestError(f"invalid JSON in {source_path}: {exc}") from exc
    root = _mapping(raw, "manifest")
    shared_schema = root.get("schema")
    source = _version(root.get("source"), "source", shared_schema)
    target = _version(root.get("target"), "target", shared_schema)
    registry = VersionRegistry()
    registry.register(source)
    registry.register(target)
    try:
        storage_raw = _mapping(root.get("storage"), "storage")
        storage = StorageEstimate(
            _required_int(storage_raw, "source_bytes", "storage"),
            _required_int(storage_raw, "extra_bytes", "storage"),
        )
    except ValueError as exc:
        raise ManifestError(f"invalid storage: {exc}") from exc
    return Manifest(
        registry=registry,
        source=source.identity,
        target=target.identity,
        storage=storage,
        limits=_limits(root.get("limits")),
    )


def require_manifest_versions(manifest: Manifest) -> tuple[VersionSpec, VersionSpec]:
    try:
        return (
            manifest.registry.resolve(manifest.source),
            manifest.registry.resolve(manifest.target),
        )
    except UnknownDatabaseVersion:
        raise
