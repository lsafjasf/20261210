"""延迟模型与分位数统计。

延迟以毫秒为单位，使用确定性伪随机生成器，保证仿真可复现。
"""

from __future__ import annotations

import random


def percentile(samples: list[float], pct: float) -> float:
    """返回样本的 pct 分位数（线性插值），空列表抛出 ValueError。"""
    if not samples:
        raise ValueError("percentile requires at least one sample")
    if not 0.0 <= pct <= 100.0:
        raise ValueError("pct must be within [0, 100]")
    ordered = sorted(samples)
    if len(ordered) == 1:
        return ordered[0]
    rank = (pct / 100.0) * (len(ordered) - 1)
    low = int(rank)
    high = min(low + 1, len(ordered) - 1)
    fraction = rank - low
    return ordered[low] + (ordered[high] - ordered[low]) * fraction


class LatencyModel:
    """各路径的延迟分布。

    - 本地命中：网络 + 分片查询，均值 8ms，p99 约 20ms。
    - 对端集群回退命中：多一跳内部 RPC，均值 25ms，p99 约 55ms。
    - 回源：源站读取 + 回填，均值 80ms，尾延迟较高。
    数值均为合成参数，单位毫秒。
    """

    def __init__(self, seed: int = 17) -> None:
        self._rng = random.Random(seed)

    def local_hit_ms(self) -> float:
        return max(1.0, self._rng.gauss(8.0, 4.0))

    def peer_hit_ms(self) -> float:
        return max(5.0, self._rng.gauss(25.0, 10.0))

    def origin_fetch_ms(self) -> float:
        # 对数正态分布给出更真实的长尾。
        value = self._rng.lognormvariate(4.25, 0.35)
        return max(20.0, value)
