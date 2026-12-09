# 缓存集群替换：双集群预热与渐进交接

## 需求与机制映射

| 需求 | 落地机制 | 代码位置 |
| --- | --- | --- |
| 双集群预热，新节点先获得部分请求工作集 | 稳定哈希把键划分为预热子集，按 `warm_fraction` 从 10% 爬坡到 100%，同一键的归属不随请求变化 | `cache_migration/router.py`、`migration.py` |
| 预热不放大回源 | 新集群未命中先回退老集群（对端命中），两者都未命中才回源一次并双向回填，避免双集群各回源一次 | `DualClusterRouter.route` |
| 回源流量 ≤ 基线 2 倍 | 滑动窗口回源预算硬守卫，超限请求被拒绝并计入错误命中；基线在预热前实测得到 | `cache_migration/origin.py` |
| 正式交接后错误命中为 0 | 门禁硬性要求窗口内错误数为 0；交接后继续独立观测 | `MigrationController.evaluate_gate` |
| 命中率 ≥ 70% | 同时考核整体命中率与新集群直命中率（不含对端回退），防止老集群“代打”掩盖新集群未就绪 | `migration.py` |
| p99 ≤ 150 ms | 本地命中、对端回退、回源三路径独立延迟分布；门禁对窗口内全量延迟样本计算 p99 | `latency.py`、`migration.py` |
| 预热可延长 10 分钟 | 扩展窗口增加 `extension_ticks`（1 个 tick 代表 1 分钟），仅允许一次 | `MigrationConfig`、`request_extension` |
| 扩展期可用额外 25% 空间 | 扩展生效时新集群容量调整为 1.25 倍基线，交接完成后回收至基线容量 | `extended_capacity`、`reclaim_extra_capacity` |
| 不达标不交接 | 门禁失败进入 `rolled_back`，流量继续留在老集群，新集群不接管 | `migration.py`、`tests/test_simulation.py` |

## 交接门禁（滚动窗口同时满足）

1. 错误命中数 = 0（回源被预算守卫拒绝也算错误）。
2. 整体命中率 ≥ 70%。
3. 新集群直命中率 ≥ 70%，确保工作集真正建立在新集群上。
4. p99 延迟 ≤ 150 ms。
5. 回源速率 ≤ 基线 × 2。

任一项不满足则继续预热；到达窗口上限仍不满足则回滚，不执行交接。

## 组件

- `cache.py`：分片 LRU 与集群，支持在线扩缩容（缩容按 LRU 淘汰）。
- `origin.py`：源站计数器与回源预算守卫。
- `latency.py`：确定性延迟模型与分位数计算，仿真可复现。
- `router.py`：双集群路由、预热子集、对端回退、交接后独立服务。
- `migration.py`：阶段机（steady → warming → cut_over / rolled_back）与门禁。
- `simulation.py`：Zipf 工作负载、基线测量、端到端迁移与交接后观测。

## 运行

```bash
python3 run_demo.py
python3 -m unittest discover -s tests -v
```

仅使用 Python 标准库，无需安装依赖。

## 典型仿真结果

默认配置（5000 键 Zipf 工作负载、2000 请求/tick、60 tick 预热）：

- 门禁：错误 0%、命中率 88%、新集群直命中 84%、p99 ≈ 117 ms、回源 0.78× 基线。
- 交接后 5 个 tick：错误持续为 0、命中率约 85%、p99 稳定在 120 ms 上下。
- 冷集群/容量不足场景门禁拒绝交接并回滚；启用 10 分钟扩展与 +25% 容量后可通过。
