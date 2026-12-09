"""Stable data contracts shared by preflight, runtime, and cutover."""

from __future__ import annotations

from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Mapping


@dataclass(frozen=True, slots=True)
class FieldSpec:
    """Logical semantics of one field, independent of physical storage syntax."""

    name: str
    logical_type: str
    nullable: bool = False
    unit: str | None = None
    encoding: str = "native"
    enum_codes: tuple[tuple[int, str], ...] = ()
    precision: int | None = None
    scale: int | None = None
    char_length: int | None = None
    timezone: str | None = None
    bit_width: int | None = None
    signed: bool | None = None
    collation: str | None = None
    has_default: bool = False
    default: object = None

    def __post_init__(self) -> None:
        if not self.name or not self.logical_type:
            raise ValueError("field name and logical_type are required")
        if self.enum_codes:
            codes = {code for code, _ in self.enum_codes}
            if len(codes) != len(self.enum_codes):
                raise ValueError(f"duplicate enum code on {self.name!r}")

    @property
    def semantic_key(self) -> tuple[object, ...]:
        return (
            self.name,
            self.logical_type,
            self.nullable,
            self.unit,
            self.encoding,
            self.enum_codes,
            self.precision,
            self.scale,
            self.char_length,
            self.timezone,
            self.bit_width,
            self.signed,
            self.collation,
            self.has_default,
            repr(self.default),
        )


@dataclass(frozen=True, slots=True)
class SchemaSpec:
    dataset: str
    fields: tuple[FieldSpec, ...]

    def __post_init__(self) -> None:
        if not self.dataset:
            raise ValueError("dataset is required")
        names = [item.name for item in self.fields]
        if len(names) != len(set(names)):
            raise ValueError(f"duplicate field names in {self.dataset!r}")

    @property
    def by_name(self) -> Mapping[str, FieldSpec]:
        return MappingProxyType({item.name: item for item in self.fields})


@dataclass(frozen=True, slots=True)
class VersionIdentity:
    """An exact engine/version pair; never inferred from feature probes."""

    engine: str
    version: str

    def __post_init__(self) -> None:
        if not self.engine.strip() or not self.version.strip():
            raise ValueError("engine and version must be non-empty")


@dataclass(frozen=True, slots=True)
class VersionSpec:
    identity: VersionIdentity
    schema: SchemaSpec
    features: frozenset[str] = field(default_factory=frozenset)

    def supports(self, feature: str) -> bool:
        return feature in self.features


@dataclass(frozen=True, slots=True)
class MigrationLimits:
    """Production budgets. Defaults are the approved upper bounds."""

    cutover_timeout_s: float = 10.0
    max_dual_write_extension_s: float = 300.0
    max_extra_storage_ratio: float = 0.30
    read_p99_limit_ms: float = 150.0
    min_shadow_samples: int = 100
    max_shadow_mismatches: int = 0

    def __post_init__(self) -> None:
        if self.cutover_timeout_s <= 0 or self.cutover_timeout_s > 10:
            raise ValueError("cutover_timeout_s must be in (0, 10]")
        if not 0 <= self.max_dual_write_extension_s <= 300:
            raise ValueError("max_dual_write_extension_s must be at most 300")
        if not 0 <= self.max_extra_storage_ratio <= 0.30:
            raise ValueError("max_extra_storage_ratio must be at most 0.30")
        if self.read_p99_limit_ms <= 0 or self.read_p99_limit_ms > 150:
            raise ValueError("read_p99_limit_ms must be in (0, 150]")
        if self.min_shadow_samples < 1:
            raise ValueError("min_shadow_samples must be positive")
        if self.max_shadow_mismatches != 0:
            raise ValueError("field semantic mismatches must be zero")


@dataclass(frozen=True, slots=True)
class StorageEstimate:
    source_bytes: int
    extra_bytes: int

    def __post_init__(self) -> None:
        if self.source_bytes <= 0 or self.extra_bytes < 0:
            raise ValueError("invalid storage estimate")

    @property
    def ratio(self) -> float:
        return self.extra_bytes / self.source_bytes
