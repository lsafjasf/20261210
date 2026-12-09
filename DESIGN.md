# 会话迁移设计说明

## 目标

为会话存储增加跨两个实例的迁移模式，保证切换窗口内客户端看到同一登录身份和权限代际，并满足：

- 重复登录不产生重复会话槽位；
- 迁移和回滚不丢失会话或心跳；
- 切换在 10 秒内完成；
- 回滚后新会话在 5 秒内可读；
- 源实例旧会话保留 1800 秒后回收；
- 迁移相关内存增量不超过 128 MiB。

## 状态机

```text
INITIAL -> SNAPSHOT -> CATCHING_UP -> ACTIVE_TARGET
                                   |
                                   v
                              ROLLING_BACK -> ACTIVE_SOURCE
```

- `SNAPSHOT`：源存储生成规范化快照，经传输层 JSON 往返后由目标原子加载。
- `CATCHING_UP`：快照携带源操作游标；本实现的基准在切流前没有开放写窗口，因此 catch-up 为零。
- `ACTIVE_TARGET`：协调器把 `active` 指向目标；目标写入通过 FIFO 复制队列反向同步到源，为回滚保留完整副本。
- `ROLLING_BACK`：先 `drain()` 复制队列，再比较双实例指纹；一致后把活动路由切回源。
- `ACTIVE_SOURCE`：回滚完成；探针直接从源读取并计时。

## 幂等与身份代际

`SessionStore.login` 有两层索引：

1. `request_id -> session_id`：同一登录请求的并发或重复投递只返回原会话。
2. `login_key -> session_id`：同一业务登录键使用不同请求 ID 时复用同一会话。

会话记录保存 `identity_id`、`generation` 和 `roles`。快照、操作复制和回滚都原样携带这些字段；验收逐个比较源/目标代际，任何不一致都会进入 `generation_mismatch_ids`。

## 顺序复制

并发线程只通过 `MigrationCoordinator` 写活动实例。协调器的顺序锁保证“分配操作序号”和“放入复制队列”按同一顺序发生；`OrderedReplicator` 只有一个发送线程，因此备用实例收到的操作顺序与活动实例提交顺序一致。

每个 `Operation` 有 `op_id=<instance>:<seq>`。`SessionStore.apply_operation` 维护已应用 ID 集合，传输层即使因 `duplicate_deliveries` 重复调用，也不会重复应用或回退计数。

## 校验和验收

`SessionRecord.fingerprint()` 与 `SessionStore.fingerprint()` 使用 `sort_keys=True` 的紧凑 JSON 和 SHA-256。验收比较：

- 迁移后源/目标总指纹；
- 每个初始会话是否存在；
- 每个会话权限代际；
- 每个会话心跳计数；
- 重复请求和登录键复用返回的会话集合；
- 回滚探针在源上的存在、代际和心跳复制；
- 回滚后的双实例指纹。

`benchmark.py` 输出与验收报告同构的 JSON，并把每个场景的布尔门禁展开到顶层 `checks`。`tests/` 同时覆盖单元不变量和小型端到端场景；默认套件使用 900 个主会话、7000 个内存专项会话和三个混沌种子。

## 内存与保留

`MemoryMeter` 对快照会话和附加索引开销做保守逻辑计量，峰值受 128 MiB 限制。内存专项另外读取 Linux `VmRSS` 计算实际 RSS 增量，并以 7000 个 384 字节载荷会话验证。

`RetentionQueue` 使用堆按 `due_at_ns` 排序。调度时不弹出条目；只有 `reap_due(now, store)` 在到期后弹出并删除对应会话。基准用可注入的纳秒时钟分别检查 `delay-1s` 不回收和 `delay+1s` 全部回收，避免真实等待 30 分钟。

## 替换真实传输

协调器依赖 `InProcessTransport` 的 `send_snapshot` 和 `send_operation` 两个方法。接入真实系统时，可实现同样接口：

- 快照使用对象存储或分批 RPC；
- 操作使用有序日志、Kafka 分区键或单写者队列；
- 传输层保留重试、超时和重复投递；
- 接收端继续使用 `op_id` 幂等应用；
- 切流/回滚前等待复制位点追上并校验指纹。
