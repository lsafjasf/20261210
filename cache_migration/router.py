"""双集群路由器：预热分流、对端回退与回源预算执行。"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass

from .cache import CacheCluster
from .latency import LatencyModel
from .origin import Origin, OriginBudget, OriginOverloaded

NEW_HIT = "new_hit"
OLD_HIT = "old_hit"
PEER_FALLBACK_HIT = "peer_fallback_hit"
ORIGIN_FETCH = "origin_fetch"
ERROR = "error"


@dataclass
class RouteResult:
    key: str
    served_by: str
    outcome: str
    latency_ms: float

    @property
    def is_error(self) -> bool:
        return self.outcome == ERROR

    @property
    def is_hit(self) -> bool:
        return self.outcome in (NEW_HIT, OLD_HIT, PEER_FALLBACK_HIT)


class DualClusterRouter:
    """把请求路由到新旧两个集群。

    预热期：按 ``warm_fraction`` 把稳定的键子集交给新集群；新集群未命中时
    先回退老集群，老集群也没有才回源，避免双集群各回源一次导致回源翻倍。
    交接后：新集群承担全部流量；未命中直接回源并回填。
    """

    def __init__(
        self,
        old_cluster: CacheCluster,
        new_cluster: CacheCluster,
        origin: Origin,
        budget: OriginBudget,
        latency: LatencyModel,
    ) -> None:
        self.old = old_cluster
        self.new = new_cluster
        self.origin = origin
        self.budget = budget
        self.latency = latency
        self.warm_fraction = 0.0
        self.cut_over = False

    def set_warm_fraction(self, fraction: float) -> None:
        if not 0.0 <= fraction <= 1.0:
            raise ValueError("fraction must be within [0, 1]")
        self.warm_fraction = fraction

    def in_warm_subset(self, key: str) -> bool:
        """稳定哈希决定键是否进入预热子集，与请求次数无关。"""
        if self.warm_fraction <= 0.0:
            return False
        if self.warm_fraction >= 1.0:
            return True
        digest = hashlib.blake2b(
            f"warm::{key}".encode("utf-8"), digest_size=8
        ).digest()
        point = int.from_bytes(digest, "big") / float(1 << 64)
        return point < self.warm_fraction

    def resize_new_cluster(self, capacity: int) -> None:
        self.new.resize(capacity)

    def _origin_path(self, key: str, served_by: str) -> RouteResult:
        try:
            self.budget.acquire()
        except OriginOverloaded:
            return RouteResult(key, served_by, ERROR, self.latency.local_hit_ms())
        latency = self.latency.origin_fetch_ms()
        value = self.origin.fetch(key)
        assert value
        self.old.put(key)
        self.new.put(key)
        return RouteResult(key, served_by, ORIGIN_FETCH, latency)

    def route(self, key: str) -> RouteResult:
        if self.cut_over:
            if self.new.get(key):
                return RouteResult(
                    key, self.new.name, NEW_HIT, self.latency.local_hit_ms()
                )
            return self._origin_path(key, self.new.name)

        if self.in_warm_subset(key):
            if self.new.get(key):
                return RouteResult(
                    key, self.new.name, NEW_HIT, self.latency.local_hit_ms()
                )
            if self.old.get(key):
                self.new.put(key)
                return RouteResult(
                    key,
                    self.new.name,
                    PEER_FALLBACK_HIT,
                    self.latency.peer_hit_ms(),
                )
            return self._origin_path(key, self.new.name)

        if self.old.get(key):
            return RouteResult(
                key, self.old.name, OLD_HIT, self.latency.local_hit_ms()
            )
        return self._origin_path(key, self.old.name)
