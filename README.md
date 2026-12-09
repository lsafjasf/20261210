# 20261210

Repository initialized for 20261210.

## 双代解析服务（dual-generation resolver）

解析服务支持两代域名结果的并行服务与渐进淘汰：在新旧地址集合的
可观测窗口内共同承接流量，随后按权重把流量渐进迁移到新一代，
旧代在权重归零并经过保留期后退役。

### 结构

- `resolver/types.go` — 地址、代际（Generation）与原子快照；快照是
  并行服务窗口的最小单元（旧代 + 新代 + 新代权重 + 健康位图）。
- `resolver/resolver.go` — 双代解析器。`Publish` 安装新代后，rollout
  循环按 `RolloutStep/RolloutInterval` 渐进抬升新代权重，权重到 1 且
  经过 `RetireGrace` 后旧代退役。选择时按权重随机落代，并跳过所有
  已知不健康地址；落代无健康地址时回退到另一代。
- `resolver/health.go` — 主动健康检查器。失效地址在一个检查周期内
  从服务快照中剔除（收敛预算 5s 之内）。
- `resolver/refresh.go` — 自适应刷新器。有效轮询间隔为基线的
  `1/0.7` 倍，即刷新频率降低 30%；代际未变化时跳过下游工作。
  正确性不依赖刷新频率（失效剔除由健康检查器负责）。
- `resolver/metrics.go` — 可观测窗口：错误地址命中、选择成功率、
  额外延迟样本、失效收敛、刷新计数、代际切换次数。
- `cmd/resolvedemo` — 端到端仿真，打印 SLO 报告。

### SLO 映射

| 指标 | 目标 | 实现与验证 |
| --- | --- | --- |
| 错误地址命中 | 0 | 选择器结构性跳过已知坏地址；`TestZeroErrorHitsAndSuccessRate` |
| 失效收敛 | <= 5s | 健康检查周期内剔除；`TestStaleConvergence` |
| 额外延迟 | <= 20ms | 双代查找为无锁快照读；p99 见报告 |
| 刷新频率 | 降低 30% | `BaselineIntervalFor`；`TestRefreshFrequencyReduction` |
| 健康上游选择成功率 | >= 99.9% | 跨代回退；仿真与单测断言 |

### 运行

```sh
go test ./resolver/ -v
go run ./cmd/resolvedemo
```
