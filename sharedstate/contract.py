"""Canonical semantic contract shared by every process generation.

The semantic key covers more than a display version.  It covers the wire
contract that makes writes from two generations mutually interpretable:
key encoding, value encoding, revision semantics, checksum algorithm and the
append-only ledger format.  Equal semantic keys therefore mean that a write
from either generation has exactly the same meaning.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from functools import lru_cache
from typing import Mapping, Sequence


SEMANTIC_VERSION = "1.4.2"
CONTRACT = {
    "schema": "shared-state/1",
    "key_encoding": "utf-8",
    "value_encoding": "raw-bytes",
    "revision": "monotonic-integer",
    "checksum": "sha256",
    "ledger": "append-only",
    "authority": "epoch+semantic-key",
}


@dataclass(frozen=True)
class GenerationView:
    epoch: int
    semantic_version: str
    semantic_key: str


@dataclass(frozen=True)
class ActiveView:
    epoch: int
    semantic_version: str
    semantic_key: str


@dataclass(frozen=True)
class CompatibilityResult:
    ok: bool
    semantic_version: str
    semantic_key: str
    checks: Mapping[str, bool]
    error: str | None = None

    def as_dict(self) -> dict:
        return {
            "ok": self.ok,
            "semantic_version": self.semantic_version,
            "semantic_key": self.semantic_key,
            "checks": dict(self.checks),
            "error": self.error,
        }


class GenerationCompatibilityError(RuntimeError):
    """Raised when old and new generations cannot share the same state."""

    def __init__(self, result: CompatibilityResult):
        failed = [name for name, ok in result.checks.items() if not ok]
        detail = ", ".join(failed) if failed else (result.error or "unknown")
        super().__init__(f"generation compatibility check failed: {detail}")
        self.result = result


@lru_cache(maxsize=32)
def semantic_key(
    semantic_version: str = SEMANTIC_VERSION,
    contract: tuple[tuple[str, str], ...] | None = None,
) -> str:
    parts = dict(contract) if contract is not None else CONTRACT
    payload = json.dumps(
        {"semantic_version": semantic_version, "contract": parts},
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def check_compatibility(
    active: ActiveView,
    old: GenerationView,
    new: GenerationView,
    *,
    expected_semantic_version: str | None = None,
    expected_semantic_key: str | None = None,
) -> CompatibilityResult:
    """Evaluate every semantic condition needed before a handoff step."""

    expected_version = expected_semantic_version or active.semantic_version
    expected_key = expected_semantic_key or semantic_key(expected_version)
    checks = {
        "epochs_differ": old.epoch != new.epoch,
        "new_matches_active_semantic": (
            new.semantic_key == expected_key
            and new.semantic_version == expected_version
        ),
        "old_is_active_epoch": old.epoch == active.epoch,
        "old_matches_active_semantic": (
            old.semantic_key == active.semantic_key
            and old.semantic_version == active.semantic_version
            and active.semantic_key == expected_key
            and active.semantic_version == expected_version
        ),
        "old_new_semantic_equal": (
            old.semantic_key == new.semantic_key
            and old.semantic_version == new.semantic_version
        ),
    }
    return CompatibilityResult(
        ok=all(checks.values()),
        semantic_version=expected_version,
        semantic_key=expected_key,
        checks=checks,
        error=None if all(checks.values()) else "semantic generations differ",
    )


def aggregate_semantic_versions(versions: Sequence[str]) -> str | None:
    """Return the sole version in a set, or ``None`` for disagreement."""
    if not versions:
        return None
    first = versions[0]
    return first if all(item == first for item in versions) else None
