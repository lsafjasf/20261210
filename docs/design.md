# 数据库切换模式设计：连接、事务租约与未完成请求的协同收敛

> 状态：可运行原型 v1 ｜ 运行方式：`python3 -m dbswitch.simulation`、`python3 -m unittest discover -s tests -v`

## 1. 问题与验收口径

数据库从旧代际（old generation）切换到新代际（new generation）时，系统里同时存在三类必须一起收敛的状态：

1. **连接**：连接池中的长连接，部分空闲、部分正被事务占用；
2. **事务租约**：每个在途事务持有一个绑定到具体连接的租约，租约代表“该连接/事务的写权限与释放责任”；
3. **未完成请求**：已到达但尚未开始事务（或正在排队）的请求。

如果只切换路由配置，会出现旧连接上的长事务仍在写、排队请求被分到已栅栏的旧库、同一 request 重试在两个库各写一次等问题。本设计把三者放进**同一个状态机、同一把协调锁、同一个提交点**推进。

验收 SLO 与代码位置：

| SLO | 阈值 | 强制执行点 | 验证 |
| --- | --- | --- | --- |
| 失败请求率 | `< 0.1%` | 队列超时才计失败且预算 1s；切换失败回滚而非丢弃 | `tests/test_slo.py`、仿真报告 |
| 双写冲突 | `0` | `CommitFence` 全局 request_id 幂等 + `Database` epoch 门禁 | `test_duplicate_retries_*` |
| 恢复时间 | `≤ 5s` | `SwitchLimits.max_switch_seconds=5.0`；排空 `drain_timeout=0.8s` | 报告 `elapsed_seconds` 断言 |
| 新请求排队 | `≤ 1s` | `max_queue_seconds=1.0`，条件变量带 deadline 等待 | `switcher.max_queue_wait` |
| 吞吐短时下降 | `≤ 20%` | 切换邻域滑动窗口吞吐/基线 `≥ 0.80` | `throughput_profile` |
| 旧租约安全 | 确认释放前不得复用 | `RELEASE_PENDING` 隔离 + `LeaseManager.migrate` 前置条件 | `tests/test_leases.py` |

预算是 `@dataclass(frozen=True, slots=True)`，构造时校验上下界（例如 `drain_timeout ≤ max_queue`），运行期无法赋值放宽；尝试修改会抛 `FrozenInstanceError`。

## 2. 架构

```
                 ┌──────────────────────── DatabaseSwitcher ───────────────────────┐
 请求线程 ──▶    │  request() 路由循环 + 有界队列 _pending + RequestRecord        │
                 │  threading.Condition(RLock) 驱动 Phase 转换与唤醒               │
                 │                                                                │
                 │  ┌──────────────┐  ┌──────────────┐  ┌──────────────────────┐  │
                 │  │ ConnectionPool│  │ LeaseManager │  │ CommitFence          │  │
                 │  │ old(gen=1)   │  │ 租约状态机    │  │ request_id 幂等账本   │  │
                 │  │  /new(gen=2) │  │ 释放确认栅栏  │  │ 跨代际共享，只出一张回执│  │
                 │  └──────┬───────┘  └──────┬───────┘  └──────────┬───────────┘  │
                 │         ▼                 ▼                       ▼              │
                 │  ┌──────────────────────────────────────────────────────────┐   │
                 │  │ Database(old, epoch=1, fenceable) / Database(new, epoch) │   │
                 │  │ epoch 写门禁 + 库内 request_id 去重 + Receipt              │   │
                 │  └──────────────────────────────────────────────────────────┘   │
                 └────────────────────────────────────────────────────────────────┘
```

- `Database` 是对一个物理端点的内存建模：`writable` 表示写权限栅栏，`epoch` 是代际内的写世代号；`write()` 同时检查可写与 epoch，并做库内幂等。
- `ConnectionPool` 固定容量、按代际命名，连接状态为 `READY / IN_USE / DRAINING / RELEASE_PENDING / CLOSED`。
- `LeaseManager` 维护租约 `ISSUED → RELEASE_PENDING → RELEASED → MIGRATED`（成功确认释放可直达 `RELEASED`）。
- `CommitFence` 位于两个库之前，是与代际无关的幂等决策记录；它记录每个 request_id 的首张回执与唯一属主库。

## 3. 切换状态机与时间线

```
NORMAL_OLD ──switch()──▶ PREPARING ──warm(new)+probe──▶ DRAINING
                              │                            │
                              │ probe/warm 失败            │ 等待 old 活跃租约归零
                              ▼                            ▼
                     ROLLING_BACK ◀──────── 排空超时/连接未干净释放
                              │
                              ▼
                         STABLE_OLD（旧库 resume、旧池 resume，排队请求被唤醒回旧路由）

DRAINING ──租约排空且快照干净──▶ COMMITTING
                                   │ old.fence()（旧库拒写）
                                   │ new.activate(old_epoch+1)（新 epoch 前进、可写）
                                   ▼
                             原子提交点：
                             1) 所有 _pending 记录标记 migrated 并计数
                             2) migrate_released(old→new) 归档已确认旧租约
                             3) Phase = STABLE_NEW + notify_all
                             4) old_pool.retire_idle() 关闭 DRAINING 空闲连接
                             ▼
                         STABLE_NEW（新请求走新池/新 epoch；旧连接全部 CLOSED）
```

关键时序（600 请求、32 连接、每请求服务 80ms、到达 300/s，切换在负载 1s 处触发）：

1. `t≈1.00s`：进入 `PREPARING`，预热新池 32 条连接并探测新库；微秒级。
2. 进入 `DRAINING`：旧池停止分配，空闲 `READY` 连接转 `DRAINING`，`_retire_on_release=True`；在途约 24 个事务的租约仍 `ISSUED`。
3. 切换线程在条件变量上等待 `leases.active_count(old)==0`，deadline 为 `min(5s, now+0.8s)`；每个完成的请求在 `finally` 中确认释放租约与连接并 `notify_all`。
4. 排空期间到达的请求在路由循环中看到 `DRAINING/COMMITTING`，登记 `RequestRecord` 进入 `_pending`，以 `now+1s` 为 deadline 等待；实测排队峰值约 0.08s。
5. 约 `t≈1.08s`：在途租约全部确认释放，旧池快照无 `IN_USE/RELEASE_PENDING`；进入 `COMMITTING`，栅栏旧库、激活新 epoch=2。
6. 原子提交点把约 24 个排队记录标记 `migrated`，归档约 300 个已释放旧租约，置 `STABLE_NEW` 并广播；排队线程被唤醒后在新池获取连接、以 epoch=2 提交。
7. `retire_idle()` 关闭所有 `DRAINING` 旧连接；报告 `old_connections_retired=32`。实测 `switch()` 总耗时约 0.08s。

回滚时间线：目标探测失败发生在 `PREPARING`（尚未排空、尚未栅栏），直接 `old.resume()` + `old_pool.resume()` 回到 `STABLE_OLD`；排空超时或激活失败发生在更后阶段时，同样恢复旧库写权限与旧池 `DRAINING→READY`，并广播唤醒排队请求回旧路由。回滚报告 `switched=False, recovered=True`，修复目标后允许从 `STABLE_OLD` 再次 `switch()`。

## 4. 三类资源如何“同时迁移、逐步收敛”

**连接收敛。** 构造时旧池即预热到容量；切换准备阶段新池预热。`begin_drain()` 后旧池拒绝新的 `acquire()`（路由循环捕获 `SwitchError` 后短等重试，下一轮即进入排队分支），空闲连接转 `DRAINING`；占用中的连接随事务结束按释放确认结果处理：确认释放且处于排空期 → `CLOSED`；未确认 → `RELEASE_PENDING` 隔离。提交点 `retire_idle()` 关闭剩余 `DRAINING`。最终快照 `ready=in_use=draining=release_pending=0, closed=capacity`，即 `PoolSnapshot.converged`。回滚时 `resume()` 把 `DRAINING` 全部还原为 `READY` 并关闭“释放即退役”标志。

**租约收敛。** 每个请求在拿到连接后立即 `LeaseManager.issue()` 租约并 `pool.bind()`，租约与连接一一对应。成功提交走 `begin_release(confirmed=True)` → `RELEASED`，连接按池策略归还或关闭；提交异常/中断走 `confirmed=False` → 租约与连接同时进入 `RELEASE_PENDING`。切换的排空循环以 `active_count`（`ISSUED+RELEASE_PENDING`）为闸门，因此“结果未知”的事务不会被悄悄跳过：它要么在 0.8s 内由业务完成确认，要么触发回滚。切换提交点调用 `migrate_released(old,new)` 把所有已确认旧租约归档为 `MIGRATED`（带 `migrated_generation`），形成审计链；显式跨代际迁移则用 `migrate(old_id, ...)` 签发后继租约，且**前置条件是旧租约状态恰为 `RELEASED`**，否则抛 `LeaseReuseError`。`MIGRATED` 租约不能再 `begin_release`。

**请求收敛。** 请求路由是一个“读阶段 → 选代际 → 取连接/发租约”的循环，全程在协调条件锁内完成状态判断与资源绑定；真正的业务执行（`operation_delay`、提交）在锁外，避免长事务阻塞状态机。`DRAINING/COMMITTING` 阶段的请求进入有界队列；提交点在同一把锁内把所有 pending 置 `migrated=True` 并把阶段切到 `STABLE_NEW` 后才广播，因此被唤醒的请求要么看到新阶段走新库，要么（回滚）看到 `STABLE_OLD` 走旧库，不存在“标记了迁移却仍写旧库”的窗口。队列等待使用 `deadline = queued_at + 1s` 与 `Condition.wait(timeout)`，超时弹出队列、计失败并抛 `QueueTimeoutError`。

三者共享同一把 `Condition(RLock)` 与同一次阶段转换：连接池和租约管理器的回调在各自锁外触发协调广播，锁顺序固定为“协调锁 → 租约锁/池锁”，避免反向加锁死锁。

## 5. 零双写冲突的两层防护

1. **路由/世代层**：提交点先 `old.fence()`（旧库 `writable=False`）再 `new.activate(old_epoch+1)`；之后任何携带旧 epoch 或打到已栅栏旧库的写入都被 `Database.write` 拒绝并计数 `rejected_stale_writes`。
2. **幂等账本层**：`CommitFence.commit` 以 `request_id` 为键。首次提交成功后保存 `Receipt` 与唯一属主库；任何重试（同库重放或跨代际重试）都直接返回首张回执，**不再调用 `Database.write`**，并分别累计 `same_store_replays / cross_store_replays`。因此即使“请求已在旧库提交但响应丢失、客户端在切换后重试到新库”，新库也不会产生第二条变更。

`dual_write_conflicts()` 统计“同一键实际触碰多个库”的数量与同键不同载荷的冲突；在所有写入经围栏的前提下恒为 0。仿真的 `duplicate-retries` 场景显式验证：跨库重试返回旧回执、16 线程同键并发只产生一张回执、旧库与新库各只有一个真实 apply、陈旧 epoch 直写被拒。

## 6. SLO 测量方法与稳定性

- 负载驱动：600 个工作线程按 `i/300s` 错峰到达（目标到达率 300/s），每请求固定服务 80ms，池容量 32（服务能力约 640/s，稳态利用率约 0.75）；主线程在 t=1.0s 触发一次真实 `switch()`。
- 失败率：统计工作线程异常与协调器 `_requests_failed`；本负载 0 失败，样本量 600（2000 规模同样 0）。
- 排队：取协调器在路由突破点记录的 `max_queue_wait`（入队到拿到路由，不含业务服务时间），多轮稳定在 0.078–0.081s。
- 恢复：直接取 `SwitchReport.elapsed_seconds`（切换线程内单调时钟），正式切换约 0.078–0.083s；不健康目标回滚为微秒级。所有断言阈值保留数量级余量（5s vs 0.08s，1s vs 0.08s，0.80 vs 0.86）。
- 吞吐：收集每个请求完成时间戳；基线为切换前 0.5s 窗口完成率；在切换中心 ±0.5s 范围内以 0.05s 步长滑动 0.5s 窗口，取最低完成率与基线之比。该口径排除了负载启动填充与尾部排空的边界伪影，测得最差比值约 0.86（即约 14% 短时回落，优于 20% 上限）。
- 并发正确性：16 线程屏障同键、40 请求混载收敛、慢事务+排队请求等场景均为真实线程；全套 14 个测试在本机连续 5 次运行全部通过（约 3.0s/次），仿真连续多轮指标一致。

## 7. 故障注入与回滚

- **新目标不可达/预热失败**：`Database(reachable=False)`，`PREPARING` 探测失败即回滚；仿真验证回滚后旧库请求成功、恢复可达后重试切换成功。
- **排空超时**：`SwitchLimits(drain_timeout_seconds=0.1)` + 0.4s 慢事务，切换在 0.1s 后回滚；切换期间排队的请求在 `STABLE_OLD` 唤醒后回旧库成功，`failure_ratio=0`。
- **提交结果不确定**：人为令旧库不可写使提交抛错，请求进入 `RELEASE_PENDING`；端到端测试证明该租约/连接阻断切换（触发排空超时回滚）、`acquire()` 不会分配隔离连接、`migrate()` 抛 `LeaseReuseError`；调用 `confirm_release` 后重试切换成功。
- **陈旧写入**：切换后直写旧库或用旧 epoch 写新库均被拒绝。

## 8. 映射到真实系统

| 原型概念 | 生产对应 |
| --- | --- |
| `Database` epoch 门禁 | 主备/双集群的写权限切换 +  fencing token（如 ZooKeeper/etcd 领导纪元、数据库 `epoch`/GTID 集合） |
| `ConnectionPool` 状态 | 应用连接池（HikariCP/pgpool/ProxySQL）的 drain、max-lifetime 与优雅关闭；负载均衡器摘流 |
| 事务租约 | 事务/行锁 + 租约表（lease_id、owner、epoch、expiry）或分布式锁；释放需提交确认（两阶段提交/事务 outbox） |
| `CommitFence` | 提交账本/outbox 上的 `request_id` 唯一约束、幂等表或去重服务；跨库重试先查账本 |
| 有界请求队列 | 入口限流 + 有界队列/信号量，排队超时返回可重试错误或降级，避免队列无限堆积 |
| 状态机与报告 | 控制面编排（切换 API、审计事件、指标），SLO 预算作为配置与发布门禁 |

生产落地时应把内存时钟/睡眠替换为真实调度与超时、把线程模型替换为异步/连接池事件循环，并以真实故障注入（网络分区、慢查询、主库 kill）校准 `drain_timeout` 与 5s 恢复预算；原型已把所有硬预算集中在 `SwitchLimits` 并在测试与仿真中强制。

## 9. 范围与局限

- 这是**编排内核与可验证模型**，不包含真实网络/磁盘 IO；`Database` 为内存实现，吞吐数字反映线程调度与协调开销下的相对趋势，绝对 QPS 不代表真实数据库。
- 仿真负载为固定服务时延的确定性模型；真实环境的慢查询/GC/网络抖动需用故障注入与压测进一步校准余量。
- 不涉及数据全量迁移/复制校验（那是 4-0028 类跨库迁移任务的范畴）；本设计假设新库数据已就绪，切换只解决“写权限、连接、租约、在途请求”的在线收敛。
