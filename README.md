# 网关连接租约 · 在线回收模式

面向十万并发长连接网关的连接租约（Connection Lease）管理与**在线回收**实现。客户端半关闭（FIN/EOF）、重复重连（同 `clientID` 新代际）、长时间沉默（空闲超时）三类失效场景发生后，容量槽位被精确、及时地重新分配；健康长连接不受影响。

全部使用 Go 标准库实现（Go 1.23+，无第三方依赖），并附带 10 万规模确定性仿真、真实 loopback TCP 集成测试与压测工具。

## 需求与达成

| 需求 | 实现与实测（本机，20 核 / Ubuntu） |
| --- | --- |
| 十万并发建连成功率 ≥ 99.9% | 100k 仿真波浪与 100k 真实 TCP 波浪均为 `100000/100000 = 100%` |
| 错误回收为 0 | 仿真审计器对 130k 生命周期事件逐条对账，违规 `0`；fence 陈旧回调探测 200/200 被拒 |
| 悬空租约为 0 | 每次运行 `acquired == reclaimed`，`Manager.VerifyQuiescent()` 通过；真实 TCP 100k 关停时 `acquired=100000 reclaimed=100000` |
| 10 秒内完成回收 | 仿真中空闲沉默→回收约 `0.5s`（500ms 超时 + 50ms 扫描），单租约回收延迟 p99 毫秒级、批量最大约 44ms；SLA 计数超限 `0` |
| 建连 p99 ≤ 200ms | 100k 仿真租约获取精确分位 p99 ≈ 7–12ms；真实 TCP 客户端感知 p99 `71ms`、服务端 accept→OK p99 `46ms` |
| 可限制突发建连 | 令牌桶（速率 + 突发容量），`AllowAt` 确定性演示与单测覆盖；限速只作用于 `Acquire`，不触碰已建健康连接 |
| 健康长连接不受影响 | 仿真中 100k 受保护连接全程存活、连接关闭计数为 0；真实 100k 波浪持有 10s 收到 438,490 个 PONG、零意外关闭 |

> 数值会随机器负载波动；验收门槛由 `internal/sim` 的 `TestFullScaleSLO` 与 `cmd/gateway-sim` 按上述阈值自动判定，不依赖人工读数。

## 架构

```
cmd/gateway-server/   真实 TCP 网关（HELLO/PING 行协议），接线 lease.Manager
cmd/gateway-load/     真实 TCP 压测客户端（wave / churn 两种模式，含 loopback 端口池）
cmd/gateway-sim/      10 万规模仿真验证 CLI，打印 SLO 报告并以退出码表示通过与否
internal/lease/       租约核心：状态机、Manager、回收器、令牌桶、指标直方图、时钟
internal/gateway/     TCP 适配层：accept、HELLO 握手、读截止时间、半关闭/空闲/错误接线
internal/sim/         10 万工作负载编排、假传输、事件审计台账、SLO 判定与报告
scripts/verify.sh     一键：gofmt + vet + go test（含 100k SLO）+ race + 仿真报告
scripts/tcp-stress.sh 一键真实 TCP：3k churn 对账 + 100k wave 端到端
```

## 租约状态机

```
            Acquire 成功
 (none) ───────────────────▶ Active ◀──────────────┐
                              │                    │ Touch（心跳刷新）
        ┌─────────────────────┼──────────────────────┘
        │ 半关闭事件          │ 重复重连替换        │ 空闲扫描/读超时
        │ ReasonHalfClose     │ ReasonReplaced      │ ReasonIdle
        ▼                     ▼                     ▼
                    Reclaiming（CAS Active→Reclaiming，唯一赢家清理）
                              │ close transport → 摘索引 → 释放容量槽（Once）
                              ▼
                         Reclaimed（终态，发审计事件）
```

所有回收入口（半关闭、替换、空闲扫描、传输错误、关停排空）都经过同一个 CAS 入口 `beginReclaim`：只有 CAS 赢家执行清理，因此**回收恰好一次、容量释放恰好一次**；并发重复回收只会得到 `ErrLeaseNotActive`/`ErrLeaseNotFound`，不会二次关闭连接或重复释放槽位。

## 防误回收与零悬空的关键设计

- **Fence 代际令牌**：每个 `clientID` 每替换一次，新租约 `fence = old.fence + 1`。旧连接的读循环退出后携带旧 `(leaseID, fence)` 回调 `ReclaimClient`，fence 不匹配即返回 `ErrStaleFence` 并计数，绝不触碰新代际健康连接。仿真对 200 个替换对注入陈旧回调，全部被拒。
- **容量信号量 + 槽位移交**：容量用 `chan struct{}`（cap = `MaxLeases`）记账，`len(sem)` 即占用槽数。重复重连是“同客户端替换”：旧租约 CAS 胜出后，新租约在同一把索引锁内入库，旧租约的槽位标记 `transferSlot` 并**直接移交给新租约**（不做 drain/send）。因此即使网关已满、没有任何其他槽释放，重复重连也必定成功，且容量永不超发、永不泄漏。
- **空闲判定线性化**：`Touch` 与扫描判定共用租约级 `activityMu`；扫描在锁内读取 `lastActive`、判断超时并完成 `Active→Reclaiming` CAS，迟到的心跳在 CAS 后只看到非 Active 状态而失效，消除“刚好在超时点到达的心跳被误收”的竞争。
- **事件驱动 + 扫描兜底的在线模式**：半关闭（读 EOF/FIN）走即时快路径；TCP 读截止时间把空闲检测放在每连接读循环（与读活动天然串行）；后台周期扫描覆盖事件丢失/假传输等兜底场景。`ModeEventOnly` 可关闭扫描。
- **准入等待而非直接拒绝**：新客户端在容量满时通过信号量等待被回收释放的槽，上限 `AdmissionTimeout`；超时才计 `AdmissionTimeout` 并返回 `ErrCapacityFull`。
- **突发限速可插拔**：`TokenBucket` 支持生产用 `Wait(ctx)` 与测试用 `AllowAt(clock)`；`BurstRate<=0` 时完全旁路，热路径零开销。
- **关闭确定性排空**：`Manager.Close` 先停扫描循环，再同步 CAS 回收全部剩余租约（`ReasonShutdown`），最后 `VerifyQuiescent` 断言 `byID/byClient/sem` 全空；`Server.Shutdown` 先关监听、再关管理器（经 Transport.Close 断开全部连接）、等待会话 goroutine 退出。
- **审计台账**：`internal/sim` 订阅全部 `acquired/reclaimed` 事件并维护地面真值（半关闭信号、替换对、最后心跳、保护集合、关停时刻），逐条校验原因合法性、代际关系、超时阈值、SLA 与“每个 acquired 恰好一个 reclaimed”。

## 回收 SLA 预算（默认配置）

默认 `IdleTimeout=3s`、`SweepInterval=200ms`、`ReclaimSLA=10s`，生产环境下“沉默→回收完成”上界约为 `IdleTimeout + SweepInterval + 清理耗时`，远小于 10s。10 万压测/仿真为了快速反馈使用更短的 `IdleTimeout`（仿真 500ms/50ms；真实 churn 2s/100ms），并仍以 10s 作为硬 SLA 断言。回收耗时指标同时记录在 `Metrics.ReclaimLatency`（桶直方图）与审计事件的精确 `ReclaimLatency` 中，超过 `ReclaimSLA` 会累加 `ReclaimSLAExceeded`。

## 运行验证

### 一键全部检查

```bash
./scripts/verify.sh
```

依次执行 `gofmt` 检查、`go vet`、`go test ./...`（`internal/sim.TestFullScaleSLO` 会在测试进程内跑完整 10 万场景并断言全部 SLO，约 2 秒）、核心包 `-race`，最后运行 `cmd/gateway-sim` 打印中文报告；任一断言失败脚本以非零码退出。

### 单独运行 10 万仿真

```bash
go run ./cmd/gateway-sim -scale full -timeout 90s   # 完整 100k
go run ./cmd/gateway-sim -scale small               # 2k 快速冒烟
```

报告包含：波浪建连精确分位（p50/p99/p999/max）、回收延迟分位、按原因分布的回收计数、9 项 SLO 判定与审计违规明细。

### 真实 TCP 端到端压测

```bash
./scripts/tcp-stress.sh 3000 100000
```

脚本会构建 `cmd/gateway-server` 与 `cmd/gateway-load` 到 `.bin/`，先跑 3k churn（真实 `CloseWrite` 半关闭、同 clientID 重连、静默客户端），再跑 100k wave（`-loopback-pool 8` 把拨入分散到 `127.0.0.1..8` 以绕过单机单目标约 2.8 万的临时端口上限；这是压测客户端的端口空间技巧，与网关逻辑无关）。也可手动：

```bash
# 终端 1
go run ./cmd/gateway-server -addr :9100 -max-leases 100000 \
  -idle-timeout 3s -sweep-interval 200ms -stats-interval 5s
# 终端 2（wave，服务端默认 3s 空闲即可，客户端周期 PING）
go run ./cmd/gateway-load -mode wave -addr 127.0.0.1:9100 \
  -clients 100000 -concurrency 1024 -hold 10s -ping-interval 2s

# churn 需要服务端短空闲超时以观察静默组回收：
go run ./cmd/gateway-server -addr :9101 -idle-timeout 2s -sweep-interval 100ms
go run ./cmd/gateway-load -mode churn -addr 127.0.0.1:9101 \
  -clients 3000 -concurrency 512 -warmup 1s -settle 7s -ping-interval 500ms
```

> 真实 100k 连接需要提高文件句柄上限（脚本已尝试 `ulimit -n 1048576`）；若 `/tmp` 是满的 tmpfs，可像 `scripts/verify.sh` 那样设置 `TMPDIR` 到工作盘。

## 配置项（`lease.Config`）

| 字段 | 默认 | 含义 |
| --- | --- | --- |
| `MaxLeases` | 100000 | 容量上限（信号量槽数），即最大并发租约 |
| `IdleTimeout` | 3s | 无 `Touch` 多久后由扫描/读超时回收 |
| `SweepInterval` | 200ms | 在线扫描周期 |
| `ReclaimSLA` | 10s | 回收耗时 SLA，超限计入 `ReclaimSLAExceeded` |
| `AdmissionTimeout` | 200ms | 满容量时等待槽位的最长时间 |
| `BurstRate` / `BurstCapacity` | 0 / =Rate | 令牌桶速率（个/秒）与突发容量；`Rate<=0` 关闭限速 |
| `Mode` | `online` | `online`=事件+周期扫描；`event_only`=仅显式事件回收 |
| `Clock` | `RealClock` | 时间源，测试可注入 `FakeClock` |
| `Metrics` / `OnEvent` | 新建 / nil | 指标注册表与生命周期事件回调（审计/观测接入点） |

`cmd/gateway-server` 的命令行参数与上表一一对应（`-max-leases`、`-idle-timeout`、`-sweep-interval`、`-reclaim-sla`、`-admission-timeout`、`-burst-rate`、`-burst-burst`、`-stats-interval`）。

## 线协议（网关示例实现）

行式 UTF-8 协议，`\n` 结尾：

- 客户端首行（`HelloTimeout` 内）：`HELLO <client-id>`；服务端回 `OK <lease-id> <fence>`，随后该连接绑定租约。
- 心跳：客户端发 `PING`，服务端回 `PONG` 并刷新租约活跃时间；任意读到的字节都计为活跃。
- 半关闭：客户端 `CloseWrite` 发送 FIN，服务端读 EOF 即走 `ReasonHalfClose` 即时回收并关闭连接。
- 重复重连：新连接用同一 `client-id` 发 `HELLO`，管理器替换旧代际并关闭旧连接。
- 沉默：服务端为每次读设置 `IdleTimeout` 截止时间，超时走 `ReasonIdle`；周期扫描是兜底。

生产接入时 `internal/lease.Manager` 不依赖具体传输：只要实现 `lease.Transport`（`Close() error`）并在会话事件中调用 `Acquire / Touch / HandleHalfClose / ReclaimClient / Reclaim` 即可对接 WebSocket、gRPC stream、自定义 TCP 协议等。

## 测试布局

- `internal/lease/manager_test.go`：代际与索引、64 并发重复回收恰好一次、fence 拒绝陈旧回调、容量超时与槽位复用、`FakeClock` 扫描语义、关闭排空与幂等。
- `internal/lease/limiter_test.go`：令牌桶突发/补充/取消、关闭旁路、直方图分位。
- `internal/gateway/server_test.go`：真实 loopback TCP 的 PING/PONG、半关闭、重复重连替换、空闲读超时、容量满拒绝与释放后回填、非法 HELLO。
- `internal/sim/sim_test.go`：`TestFullScaleSLO`（100k，默认 `go test` 执行；`-short` 跳过；`-race` 下自动放宽时序）与 `TestSmallScaleSLO`、突发演示。

## 设计边界

- 本实现是**单进程网关**的租约与容量管理；多副本网关下的全局容量/跨节点租约仲裁需要额外的共享存储或一致性协议，不在本次范围。
- 回收的“在线”指事件驱动即时回收 + 后台扫描兜底，回收动作同步完成清理并发审计事件；`OnEvent` 回调应保持非阻塞。
- 100k 真实 TCP 压测在单机 loopback 上用 `127.0.0.0/8` 地址池扩展临时端口空间；生产环境客户端端口与连接散布由真实网络和负载均衡承担。
