# 路由实例代际迁移设计

## 1. 目标与 SLA

路由实例更换必须在业务无感的前提下完成，硬性指标如下：

| 指标 | 目标 | 保障手段 |
| --- | --- | --- |
| 错误路由 | 0 | 失败自动回退到旧代际，每次故障转移计入 `misroutes` |
| 收敛时间 | ≤ 5 s | 原子切流 + 在途请求排空，`wait_drain` 受超时预算约束 |
| 重复任务 | 0 | `dedupe_key` 加单飞锁 + LRU 结果缓存，并发同键只执行一次 |
| 正常 p99 | ≤ 200 ms | 有界短排队，正常路径与排队路径分别统计 p99 |
| 流量回退 | 快速、可预演 | 单步原子回退 + 阶梯回退计划，影子流量零风险验证 |

允许请求短暂排队，但排队样本与正常样本分离，保证正常 p99 不被队列等待污染。

## 2. 模块结构

```
router_migration/
├── types.py      # Instance / RouteRequest / RouteDecision / MigrationConfig / GenState
├── metrics.py    # 线程安全计数、分位延迟、SlaReport 健康判定
├── policy.py     # 确定性哈希选路、放量阶段计划、推进/回退决策
└── router.py     # 双代际路由器、有界队列、去重缓存、状态机与排空
```

## 3. 代际状态机

```
IDLE ──begin_shadow──▶ SHADOW ──begin_ramp──▶ RAMPING ──promote──▶ PROMOTED
                          │                        │                   │
                          └────────────┬───────────┴───────────────────┤
                                      ▼                                ▼
                                 ROLLED_BACK ◀──── rollback()（任意非稳态）
                                      ▲
                                   ABORTED（废弃迁移，新代际永不接流）
```

- 状态与放量比例封装在不可变 `RoutingTable` 中，切换通过整体替换引用完成，
  对所有工作线程是原子可见的，不存在“半新半旧”的混合视图。
- `rollback()` 一步把 `ramp_percent` 置 0 并切换状态，时间复杂度 O(1)，
  这是“快速回退”的核心；`RolloutPolicy.rollback_steps` 另提供灰度阶梯用于保守回退。

## 4. 关键机制

### 4.1 代际预演（shadow）

`SHADOW` 状态下主请求仍由旧代际处理并返回，新代际只收到一份影子调用。
影子结果不返回调用方，影子异常仅记录为 `misroutes` 信号，不影响主请求成功率，
  因此可以在零生产风险下校验新代际的正确性与性能。

### 4.2 确定性渐进放量

选路基于 `blake2b(key) % 100` 与当前 `ramp_percent` 比较：

- 同一 key 在相同比例下恒定命中同一代际，避免请求在两代际间漂移；
- 比例单调上升时，命中新代际的 key 集合只扩不缩，会话粘性天然成立；
- 实测分布与目标百分比误差在 3% 以内（万级 key 样本，见 `tests/test_policy.py`）。

每个放量阶段带最小样本数与观察时长，`RolloutPolicy.evaluate` 只有在样本充分
且 SLA 全绿时才允许推进；一旦出现错误路由、重复或 p99 超标，立即给出 `ROLLBACK`。

### 4.3 零重复任务

请求携带可选 `dedupe_key`：

- 命中 LRU 缓存直接复用结果，记录一次 `duplicates` 而非执行处理函数；
- 未命中时在 per-key 单飞锁内 double-check，保证并发同键只有一个线程真正执行；
- 处理失败不写缓存，重试可以重新执行（见 `test_failed_request_is_not_cached_for_dedupe`）。

### 4.4 短暂排队与 p99 隔离

每个实例持有容量为 `queue_capacity` 的有界信号量：

- 拿到许可前的等待视为排队，超过 `acquire_timeout_s` 抛 `RouterUnavailableError`，
  绝不无限阻塞；
- 纳秒级调度抖动（< `QUEUE_EPSILON_MS`）不计为排队，避免污染正常样本；
- `MetricsRegistry` 用两个独立有序样本集分别计算正常 p99 与排队 p99，
  SLA 只对正常 p99 做 200 ms 约束，排队能力作为独立缓冲。

### 4.5 收敛与故障转移

- `promote()` 原子替换路由表后，旧代际不再接收新请求；
- `wait_drain()` 在条件变量上等待在途计数归零，预算默认 5 秒并回写真实收敛耗时；
- 新代际处理异常时自动在同一次请求内重试旧代际，调用方无感知，
  该事件同时计入 `errors` 与 `misroutes`，驱动策略层自动回退。

## 5. SLA 核验映射

| 需求条目 | 代码锚点 | 测试用例 |
| --- | --- | --- |
| 错误路由为零 | `_dispatch_once` 故障转移 + `misroutes` 计数 | `test_new_generation_failure_fails_over_to_old_and_counts_misroute` |
| 收敛 ≤ 5 s | `wait_drain` 超时预算、`mark_convergence` | `test_promote_sends_everything_to_new_and_drains_inflight` |
| 重复任务为零 | `_LRUCache` + per-key 单飞锁 | `test_dedupe_key_executes_handler_once_even_under_concurrency` |
| 正常 p99 ≤ 200 ms | 正常/排队双样本集、`SlaReport.healthy` | `test_concurrent_ramp_keeps_sla_and_no_duplicates` |
| 代际预演 | `begin_shadow` / `_shadow_call` | `test_shadow_invokes_new_without_changing_response` |
| 渐进放量 | `select_generation` / `set_ramp` | `test_ramp_splits_traffic_and_rollback_restores_all_to_old` |
| 快速回退 | `rollback` O(1) 原子切换 | `test_ramp_splits_traffic_and_rollback_restores_all_to_old` |

## 6. 设计权衡

- **同步处理模型**：组件聚焦路由与迁移编排，业务 handler 同步执行，便于用在途计数
  精确度量收敛；异步化可在 handler 内部完成，不影响状态机正确性。
- **进程内状态**：路由表与去重缓存为单进程内线程安全实现。跨进程部署时，
  去重应下沉到 Redis 等共享存储，路由表切换通过配置中心版本号广播对齐。
- **内存边界**：去重缓存与在途 map 均有界（LRU + 有界信号量），不会因 key 基数
  膨胀而 OOM；被淘汰 key 的重复请求会重新执行，这是容量与严格去重之间的显式取舍。
- **故障转移范围**：仅新代际失败时回退旧代际；旧代际本身失败属于基础可用性事件，
  如实计入 `errors` 并向上抛出，不做静默吞掉。

## 7. 操作手册

标准迁移流程（对应 `demo.py`）：

1. `begin_shadow()`：观察影子调用的正确性与延迟，确认 `misroutes == 0`；
2. `begin_ramp(1)` 后按计划逐档 `set_ramp(percent)`，每档用
   `RolloutPolicy.evaluate` 检查 SLA，返回 `ROLLBACK` 立即 `rollback()`；
3. 100% 档位稳定后调用 `promote_and_drain()`，确认返回 `converged=True`
   且 `SlaReport.convergence_ms ≤ 5000`；
4. 最终核验 `SlaReport.healthy`：错误、错误路由、重复均为 0，正常 p99 ≤ 200 ms；
5. 任何阶段出现异常信号，`rollback()` 单步切回旧代际，新代际保留现场用于排障。
