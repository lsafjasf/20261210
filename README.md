# CPU 预算动态重排控制器

按前台压力动态重排运行中的 CPU 预算，并保证以下业务 SLO：

| SLO | 阈值 |
| --- | --- |
| 前台吞吐 | >= 基线 90% |
| 前台 p99 延迟 | <= 200 ms |
| 后台进度 | 每小时 >= 基线 60% |
| 总 CPU 占用 | <= 85% |
| 低优先级任务 | 允许排队（best-effort） |

## 设计

三层优先级模型，每个控制周期输出一次预算分配（`Allocation`）：

1. **前台 (fg)**：闭环反馈控制。吞吐低于 90% 或 p99 超过 200 ms 时按比例
   提升 fg 份额；压力消退后向实际需求量回落。
2. **后台 (bg)**：按"进度债"动态计算保底份额——用当前小时剩余时间折算
   达成 60% 基线进度所需的速率，再换算成 CPU 份额。后台有积压时可吸收
   前台剩余预算加班赶工；与前台冲突时前台优先，债务在后续周期补回。
3. **低优先级 (lp)**：只在前两层满足后还有剩余预算时按 FIFO 准入，
   否则排队等待。

任何时刻 `fg + bg + lp <= 0.85`，硬上限不可突破。

## 代码结构

- `cpu_budget/slo.py` — SLO 配置（含参数校验）
- `cpu_budget/controller.py` — 反馈控制器（核心）
- `cpu_budget/scheduler.py` — 低优先级任务准入队列
- `cpu_budget/metrics.py` — 滑动窗口分位数 / EWMA
- `simulation/engine.py` — 混压仿真（前台排队延迟模型 + 后台线性进度）
- `simulation/run_demo.py` — 两小时混压场景演示与 SLO 报告
- `tests/` — 单元测试与端到端 SLO 测试

## 运行

```bash
python3 -m simulation.run_demo        # 演示场景 + SLO 报告
python3 -m unittest discover -s tests # 全部测试
```

## 接入真实系统

将 `BudgetController.step()` 输出的 `Allocation` 映射到 cgroup
`cpu.weight`/`cpu.max`（或容器运行时等效接口），每个控制周期用真实监控
数据填充 `Observation` 即可，控制逻辑无需改动。
