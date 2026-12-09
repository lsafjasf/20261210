# 有状态服务蓝绿在线交接设计

## 1. 需求与验收指标

| 指标 | 目标 | 本方案保障手段 |
| --- | --- | --- |
| 错写（双写） | 0 | 数据面围栏令牌，过期/非持有者写一律拒绝 |
| 重复任务 | 0 | 任务排他领取 + 请求级幂等表 + 完成态保护 |
| 切换耗时 | ≤ 10 s | DRAINING 排空间在途，单点提交 ACTIVE |
| 回退耗时 | ≤ 5 s | 旧实例保留 30 分钟，回退只做一次状态机 CAS |
| 双实例并行处理比例 | ≤ 0.01% | 先摘流再排空；路由收敛延迟纳入硬性 SLA |

## 2. 核心抽象

- **所有权记录（Ownership）**：每个数据分片一条，字段为 `owner / phase / epoch`。
  `phase` 取值 `ACTIVE / DRAINING / STANDBY`，`epoch` 严格单调递增，即围栏令牌。
- **所有权存储（OwnershipStore）**：基于 CAS 的强一致存储，真实系统对应
  etcd 事务、ZooKeeper znode 或带版本号的数据库行。
- **围栏资源（Fenced Resource）**：任务表、会话 KV、定时器注册表、幂等表
  都记录已见最大 `(epoch, owner)`，独立于实例自身的所有权视图做写校验。
- **实例（Instance）**：缓存所有权视图，只有 `ACTIVE` 且持有者为自己时
  才处理写请求；分区时主动拒绝写入，不依赖可能过期的本地视图。
- **交接控制器（HandoffController）**：编排排空、提交、回退的标准时序。

## 3. 围栏令牌语义

数据面对每次写请求校验 `(token, owner)`：

1. `token < 已见最大令牌`：过期实例写，拒绝并计数 `stale_writes_rejected`。
2. `token == 最大令牌` 且 `owner` 不同：非持有者重放，拒绝。
3. `token == 最大令牌` 且 `owner` 相同：当前持有者的合法幂等重试，允许。
4. `token > 最大令牌`：新持有者推进令牌，更新水印后允许。

关键点：即使旧实例处于网络分区、本地仍认为自己是 ACTIVE，它持有的
旧 epoch 也会被数据面独立拒绝。正确性不依赖实例之间的网络连通性，
只依赖强一致存储与数据面水印，这是「零错写」的根。

## 4. 切换时序（预算 10 秒）

```
控制器                 所有权存储            旧实例 blue          新实例 green
  |-- begin_handoff -->| ACTIVE->DRAINING(e+1)
  |                    |--------------------->| 停止接收新写
  |                    |                      | 排空在途请求
  |                    |----------------------------------->| 预热：加载会话/任务/定时器视图
  |<-- drain 完成 -----|                      | inflight=0
  |-- commit_cutover ->| DRAINING->ACTIVE(e+2, owner=green)
  |                    |--------------------->| 令牌即刻过期   | 令牌生效，开始处理
  |-- mark STANDBY ----|                      | 保留 30 分钟
```

- 第 1 步是一次状态机 CAS，毫秒级。
- 第 2 步排空是切换耗时的主要来源；控制器带 `drain_timeout`（默认 8 s），
  超时未排空则自动回退，保证总时长不突破 10 s 预算。
- 第 3 步是单点提交，不存在「两个 ACTIVE」的中间态。
- 网关/服务发现在 DRAINING 即刻摘除旧实例流量；客户端遇到非 ACTIVE
  响应时按相同 `request_id` 重试到新实例。

## 5. 回退时序（预算 5 秒）

接管失败（健康检查、预热失败、排空超时）时，控制器执行
`rollback`：无论当前是 `DRAINING(old)` 还是 `ACTIVE(new)`，
都通过一次 CAS 回到 `ACTIVE(old)` 并分配新 epoch。

- 新实例的令牌在回退提交后立即失效，避免回退脑裂。
- 旧实例在切换后保留 30 分钟 STANDBY，进程与热状态不销毁，
  因此回退不需要重新预热，实测在毫秒级完成，远低于 5 s 预算。
- 超过 30 分钟保留窗口后旧实例才允许下线；窗口外的回退走重新拉起流程，
  不在 5 s 预算承诺范围内。

## 6. 三类有状态负载的唯一处理

- **任务**：`claim` 带围栏校验且只允许领取 PENDING 任务，领取后写入
  `owner`；`complete` 对已 DONE 任务拒绝重复副作用。同一任务最终只由
  一个实例完成，失败重试由客户端幂等表兜底。
- **会话**：会话 KV 的每次写带 `(epoch, owner)`，旧实例的延迟写被拒绝；
  新实例从共享存储读取最新会话状态，对客户端表现为连续会话。
- **定时唤醒**：定时器注册表只接受当前令牌的注册/取消，触发即取消，
  保证每个定时器只 fire 一次；切换后由新 ACTIVE 实例接管触发循环。

## 7. 并行处理比例的口径与约束

**分子（dual_processed）**：请求在旧实例进入处理流程后，所有权在其
完成前切走，最终由新实例按相同 `request_id` 完成的请求数。
这类请求只有一次副作用（围栏 + 幂等保证），但占用了两个实例的处理资源。

**分母（requests_total）**：交接窗口内的请求总数。

仿真对照结论（见 `bluegreen/simulation.py` 的 `scenario_route_lag_stress`）：

| 网关路由收敛延迟 | 并行比例 | 是否满足 0.01% |
| --- | --- | --- |
| 0 ms（DRAINING 即刻摘流） | 0.0000% | 是 |
| 30 ms | 约 0.40% | 否，超标约 40 倍 |

因此 0.01% 预算对生产环境的硬性要求是：**DRAINING 状态必须在毫秒级
同步到网关/服务发现并完成权重摘除**，且控制器在在途清零后才提交切换。

## 8. 生产组件映射

| 原型组件 | 生产实现 |
| --- | --- |
| `OwnershipStore` | etcd 事务 / ZooKeeper / 带乐观锁的 Postgres 行 |
| 围栏水印 | 数据库 `CHECK` 约束、消息队列 producer epoch、存储过程 fencing |
| `IdempotencyTable` | Redis/数据库唯一键 `request_id`，带 TTL |
| `TimerRegistry` | 分片调度存储（如 Quartz/定时任务表）+ leader epoch |
| 客户端重试 | 网关或 SDK 的同 `request_id` 有限重试 |
| 30 分钟 STANDBY | 旧版本容器保持就绪但流量权重为 0 |

## 9. 可观测性

必须按分片暴露以下指标，并对接告警：

- `handoff_switch_seconds`、`handoff_rollback_seconds`（直方图 + 预算告警）
- `fencing_stale_write_rejected_total`（任何增长都应告警并溯源）
- `idempotency_duplicate_blocked_total`
- `handoff_dual_processed_ratio`（按交接窗口聚合，阈值 0.01%）
- `draining_inflight`、`standby_retention_remaining_seconds`

## 10. 运行方式

```bash
# 端到端仿真，打印五个场景与对照实验
python3 -m bluegreen.simulation

# 单元测试（13 个，覆盖状态机、围栏、任务排他、定时器、回退）
python3 -m unittest tests.test_ownership -v
```
