# 20261210

## 低流量节能模式（Eco Mode）

按请求活动自适应压低后台唤醒频率，业务恢复时迅速回到常规吞吐。纯 Python
标准库实现，无第三方依赖。

### 架构

- `eco_mode/governor.py`：节能状态机。常规模式以 `normal_interval` 高频唤醒；
  空闲超过 `idle_timeout` 后切到节能模式，以 `eco_interval` 低频唤醒。请求到达
  调用 `record_activity()`，通过 `threading.Event` 立即中断休眠并切回常规模式，
  同时按 `recovery_budget`（默认 100 ms）记录恢复截止时间。
- `eco_mode/scheduler.py`：
  - `FixedRateTask` 固定周期任务。节能模式只拉长检查间隔，绝不跳过到期周期；
    用整数周期计数（`due_count`）在每次唤醒时补齐，`dropped_runs`（漏执行）恒为 0，
    `catch_ups` 记录节能期被补齐且真实执行的次数。
  - `PatrolTask` 巡检任务。节能模式间隔乘以 `eco_factor=2`，即巡检频率减半。
- `eco_mode/metrics.py`：`LatencyTracker`（最近邻秩 p99）与 `CpuSampler`
  （读 `/proc/stat`，按逻辑核数归一化到 0–100%）。
- `eco_mode/server.py`：线程化 TCP 服务（行协议 `PING`/`PONG`），每个请求先
  `record_activity()` 唤醒，再记录端到端延迟。

### 指标达成

| 需求 | 实现手段 | 验证 |
| --- | --- | --- |
| 空闲 CPU ≤ 10% | 节能期唤醒间隔 20ms→200ms，事件驱动休眠 | `tests/test_cpu.py`，实测约 0.1% |
| 唤醒后 100ms 恢复基线 | Event 即时唤醒 + 100ms 恢复预算跟踪 | `tests/test_governor.py`、`tests/test_server.py` |
| 普通请求 p99 ≤ 100ms | 常规模式 20ms 轮询、请求直达处理 | `tests/test_server.py`、`tests/test_load.py` |
| 巡检频率减半 | 节能期 `eco_factor=2` | `tests/test_scheduler.py` |
| 定时任务漏执行 = 0 | 整数周期计数 + 唤醒时补齐 | `tests/test_scheduler.py` |

### 运行

```bash
python3 -m unittest discover -s tests -v   # 17 个测试
python3 demo.py                            # 端到端实测四项指标
```
