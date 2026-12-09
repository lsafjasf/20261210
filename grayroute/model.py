"""Immutable routing model and the deterministic bucket function."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, replace


BUCKETS = 10_000


@dataclass(frozen=True)
class Lane:
    """One deployable version and its two downstream targets."""

    version: str
    database: str
    message_topic: str

    def __post_init__(self) -> None:
        if not self.version or not self.database or not self.message_topic:
            raise ValueError("lane version, database, and message topic are required")


@dataclass(frozen=True)
class RolloutSnapshot:
    """An atomic control-plane view of one rollout.

    ``canary_bps`` is the percentage of traffic sent to the canary lane,
    expressed in basis points (0..10,000).  The same weight controls both
    database and message routing because a decision contains both targets.
    """

    generation: int
    canary_bps: int
    salt: str
    stable: Lane
    canary: Lane

    def __post_init__(self) -> None:
        if self.generation < 0:
            raise ValueError("generation must be non-negative")
        if not 0 <= self.canary_bps <= BUCKETS:
            raise ValueError("canary_bps must be in [0, 10000]")
        if not self.salt:
            raise ValueError("salt must not be empty")
        if self.stable.version == self.canary.version:
            raise ValueError("stable and canary versions must differ")
        if self.stable.database == self.canary.database:
            raise ValueError("stable and canary database targets must differ")
        if self.stable.message_topic == self.canary.message_topic:
            raise ValueError("stable and canary message targets must differ")

    def with_weight(self, canary_bps: int, generation: int | None = None) -> "RolloutSnapshot":
        return replace(
            self,
            canary_bps=canary_bps,
            generation=self.generation + 1 if generation is None else generation,
        )


@dataclass(frozen=True)
class RouteDecision:
    """The complete, immutable downstream assignment for one request."""

    routing_key: str
    generation: int
    bucket: int
    lane: str
    version: str
    database: str
    message_topic: str

    @property
    def is_canary(self) -> bool:
        return self.lane == "canary"

    def targets(self) -> tuple[str, str]:
        """Return database and message targets as one indivisible pair."""
        return self.database, self.message_topic


def bucket_for(salt: str, routing_key: str) -> int:
    """Map a key to a stable bucket without Python's randomized hash."""
    material = b"grayroute\0" + salt.encode("utf-8") + b"\0" + routing_key.encode("utf-8")
    digest = hashlib.blake2b(material, digest_size=8, person=b"grayroute").digest()
    return int.from_bytes(digest, "big") % BUCKETS


def route_decision(snapshot: RolloutSnapshot, routing_key: str) -> RouteDecision:
    """Choose exactly one lane and derive both downstream targets from it."""
    bucket = bucket_for(snapshot.salt, routing_key)
    lane = snapshot.canary if bucket < snapshot.canary_bps else snapshot.stable
    lane_name = "canary" if lane is snapshot.canary else "stable"
    return RouteDecision(
        routing_key=routing_key,
        generation=snapshot.generation,
        bucket=bucket,
        lane=lane_name,
        version=lane.version,
        database=lane.database,
        message_topic=lane.message_topic,
    )
