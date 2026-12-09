# 在线热补丁：双代并行 + 影子结果对照

零停服在线补丁框架。同一时刻存在最多两个**代（Generation）**：一个
`primary` 对外返回结果，一个 `shadow` 接收镜像流量、其结果只用于对照、永不
返回给调用方。主路径切换与回退都是一次原子指针交换，不中断在途请求。

## 架构

```
                       ┌─────────────────────────────┐
   请求 ───────────────▶│ Manager.Invoke              │
                       │  1. primary.Invoke  → 返回   │  主路径（同步，唯一返回点）
                       │  2. admitShadow? 采样/准入   │
                       │  3. 入队 shadowTasks（满则丢）│
                       └──────────┬──────────────────┘
                                  │ 有界 worker 池（异步、隔离）
                                  ▼
                       shadow.Invoke → Differ.Compare
                                  │
                    一致: match++  不一致: mismatch++ → Mismatch 环形记录
```

核心组件：

- `Generation`：业务逻辑的一个版本，要求并发安全；`gen-a` 旧代码、`gen-b` 补丁。
- `Manager`：注册表 + `atomic.Pointer` 持有当前 primary / shadow，角色变更无锁化热切换。
- `Differ`：结果等价判定，默认 `reflect.DeepEqual`，可注入归一化器忽略时间戳、
  随机 ID、map 顺序等易变字段，按**语义相等**判定串代。
- 有界影子 worker 池 + 队列：队列满即丢弃影子请求，绝不为影子流量无限创建 goroutine。
- `cpuSampler`：轮询 `/proc/self/stat` 计算进程 CPU 利用率，支撑 CPU 准入闭环。
- 指标：无锁计数器 + 延迟环形缓冲，输出 p99、业务错误率、匹配/串代数、影子丢弃数。

## 生命周期

1. `Register(gen-a)`、`Register(gen-b)`，均为 `idle`。
2. `Promote("gen-a")`：gen-a 成为 primary 对外服务。
3. `SetShadow("gen-b")`：补丁代接收镜像流量，与主代结果对照；串代为零才允许放量。
4. `Promote("gen-b")`：原子切换，旧主代 gen-a 自动降为 shadow 继续反向对照，全程无 `ErrNoPrimary`。
5. 一旦对照发现差异（坏补丁），`Rollback(ctx, "gen-a")` 在 3s 预算内切回上一稳定代。

## SLO 与验证映射

| SLO | 设计手段 | 验证测试 |
| --- | --- | --- |
| 结果串代为零 | 影子结果经 `Differ` 全量/采样对照，差异落 `Mismatch`，主路径结果不受影子影响 | `TestShadowDiffAndMismatch` |
| 回退 ≤ 3s | `Rollback` 仅做健康等待 + 单次原子交换，实测纳秒级；超时由 `rollbackTimeout` 兜底 | `TestRollbackUnderThreeSeconds`、`TestRollbackTimeout` |
| 业务错误率 < 0.1% | 主路径单代同步执行，影子完全隔离、错误不冒泡 | `TestBusinessErrorRate`（1 万请求 0 错误） |
| 影子 CPU ≤ +20% | 采样率 + 有界 worker 池 + 队列丢弃 + CPU 准入，四层限流 | `TestShadowCPUWithin20Percent`（稳态实测 11–16%） |
| 主路径 p99 升幅 ≤ 10% | 影子异步、无锁采样、入队非阻塞、满队即丢 | `TestPrimaryP99ShadowOverhead`（实测约 -1%） |
| 切换/回退不停服 | 角色为原子指针交换，在途请求始终有 primary | `TestZeroDowntimeSwitch`（并发流量下 0 次无主） |

## 影子成本控制（为什么不会拖垮主路径）

四层防御，按顺序生效：

1. **采样率** `WithShadowSampleRate`：无锁 xorshift 决定单请求是否镜像，默认全量，
   生产建议 0.1–0.2，从源头限制影子工作量。
2. **有界 worker 池** `WithShadowWorkers`：复用 goroutine，避免每请求创建/销毁的固定成本。
3. **有界队列 + 背压丢弃**：队列满直接计 `ShadowDropped`，影子绝不阻塞主路径。
4. **CPU 准入** `WithCPUAdmission`：进程利用率超阈值时暂停镜像，形成闭环过载保护。

## 运行

```bash
go test ./... -race           # 全量 SLO 测试 + 竞态检测
go run ./cmd/demo             # 端到端生命周期演示
go test ./hotpatch -bench .   # 基准测试
```
