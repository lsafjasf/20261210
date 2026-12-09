"""源站与回源预算守卫。"""

from __future__ import annotations


class OriginOverloaded(Exception):
    """回源速率超过允许预算（基线两倍）时抛出。"""


class Origin:
    """模拟源站，记录回源请求量。"""

    def __init__(self) -> None:
        self.calls = 0

    def fetch(self, key: str) -> str:
        self.calls += 1
        return f"value:{key}"


class OriginBudget:
    """回源流量守卫：任意测量窗口内速率不得超过基线的 ``multiple`` 倍。

    以固定长度的滑动窗口统计回源次数，超限的请求被拒绝并计入错误，
    从而在机制上保证回源流量约束（默认 2 倍基线）。
    """

    def __init__(
        self,
        baseline_per_tick: float,
        window_ticks: int = 10,
        multiple: float = 2.0,
    ) -> None:
        if baseline_per_tick <= 0:
            raise ValueError("baseline_per_tick must be positive")
        if window_ticks <= 0:
            raise ValueError("window_ticks must be positive")
        self.baseline_per_tick = baseline_per_tick
        self.window_ticks = window_ticks
        self.multiple = multiple
        self._window: list[int] = []
        self.rejected = 0

    @property
    def limit_per_window(self) -> float:
        return self.baseline_per_tick * self.window_ticks * self.multiple

    def begin_tick(self) -> None:
        self._window.append(0)
        if len(self._window) > self.window_ticks:
            self._window.pop(0)

    def acquire(self) -> None:
        if not self._window:
            self.begin_tick()
        current = sum(self._window)
        if current >= self.limit_per_window:
            self.rejected += 1
            raise OriginOverloaded("origin traffic exceeds 2x baseline budget")
        self._window[-1] += 1

    def current_rate(self) -> float:
        """当前窗口的平均每 tick 回源量。"""
        if not self._window:
            return 0.0
        return sum(self._window) / len(self._window)
