"""Exact database version registry.

No feature probing, string coercion, or "closest version" fallback is allowed.
An unregistered identity is an error because guessing could silently select the
wrong schema or converter.
"""

from __future__ import annotations

from dataclasses import dataclass

from .models import VersionIdentity, VersionSpec


class UnknownDatabaseVersion(LookupError):
    def __init__(self, identity: VersionIdentity) -> None:
        self.identity = identity
        super().__init__(
            f"unregistered database identity: {identity.engine}/{identity.version}"
        )


@dataclass(frozen=True, slots=True)
class ResolvedVersions:
    source: VersionIdentity
    target: VersionIdentity


class VersionRegistry:
    def __init__(self) -> None:
        self._versions: dict[VersionIdentity, VersionSpec] = {}

    def register(self, spec: VersionSpec) -> None:
        key = spec.identity
        existing = self._versions.get(key)
        if existing is not None and existing != spec:
            raise ValueError(f"conflicting registration for {key.engine}/{key.version}")
        self._versions[key] = spec

    def resolve(self, identity: VersionIdentity) -> VersionSpec:
        try:
            return self._versions[identity]
        except KeyError:
            raise UnknownDatabaseVersion(identity) from None

    def resolve_exact(self, engine: str, version: str) -> VersionSpec:
        return self.resolve(VersionIdentity(engine=engine, version=version))

    def require_migration(
        self,
        source: VersionIdentity,
        target: VersionIdentity,
        *,
        required_features: frozenset[str] = frozenset(
            {"shadow_read", "dual_write", "transactional_cutover"}
        ),
    ) -> tuple[VersionSpec, VersionSpec]:
        source_spec = self.resolve(source)
        target_spec = self.resolve(target)
        if source.identity.engine == target.identity.engine and source == target:
            raise ValueError("source and target identities must differ")
        missing: list[str] = []
        if "shadow_read" in required_features and not target_spec.supports(
            "shadow_read"
        ):
            missing.append("shadow_read")
        for feature in sorted(required_features - {"shadow_read"}):
            if not source_spec.supports(feature) or not target_spec.supports(feature):
                missing.append(feature)
        if missing:
            raise ValueError(f"missing required database features: {', '.join(missing)}")
        return source_spec, target_spec

    @property
    def registered(self) -> tuple[VersionSpec, ...]:
        return tuple(self._versions[key] for key in sorted(
            self._versions, key=lambda item: (item.engine, item.version)
        ))
