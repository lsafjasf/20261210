# logiso — 资源隔离的日志管道

`logiso` 为服务进程提供带资源隔离的日志输出。慢目的地与请求处理运行在
不同的资源边界上，低等级日志在压力下可丢弃，审计日志永不丢失，并支持
在线无损切换目的地。

## 设计

两条独立管道（lane）共享同一目的地，但拥有各自的 goroutine、缓冲通道和
内存闸门：

- **Durable lane（默认 `AUDIT` 及以上）**：有界通道 + 独立内存份额。
  写入失败按退避重试直到成功；目的地停顿时以背压（blocking）方式反馈，
  绝不丢弃。
- **Droppable lane（低于阈值的 `DEBUG/INFO/WARN/ERROR`）**：独立有界通道
  + 独立内存份额。缓冲或内存已满时立即丢弃并计数，`Log` 永不因此阻塞。

### 资源边界

- 两道车道内存闸门之外还有一道**全局闸门**，保证所有在途日志的估算内存
  总和不超过 `TotalMemoryBytes`（默认 256 MiB）。
- 默认份额：审计 64 MiB，可丢弃车道 192 MiB，均为 256 MiB 的硬上限。
- 慢目的地只会占满自己车道的缓冲；可丢弃车道丢日志，审计车道施加背压，
  请求 goroutine 的调度与内存不受其他车道影响。

### 在线切换

`SwitchSink` 向每条车道的有序通道插入屏障（barrier）。屏障排在切换前已
接收的所有条目之后，只有当每条车道都把切换前的条目交给旧 sink 后才返回。
因此切换是原子的：旧 sink 不会收到切换后的条目，审计链路零丢失。

## 满足的约束

| 约束 | 实现方式 |
| --- | --- |
| 慢目的地资源隔离 | 双车道各自的 goroutine / channel / 内存闸门 |
| 在线切换审计完整 | 有序屏障 + 切换后才放行新 sink |
| 吞吐 ≥ 基线 85% | 低等级走非阻塞丢弃路径，测试实测 ~100% |
| 请求 p99 ≤ 200 ms | 入队仅涉及信号量与 channel，实测微秒级 |
| 低等级可丢弃 | `tryAcquire` + 非阻塞 channel send |
| 缓冲内存 ≤ 256 MB | 全局内存闸门硬上限，测试断言峰值 |

## 验证

```sh
# 功能与竞态（SLA 用例除外，便于快速回归）
go test -race -short ./...

# 含慢目的地 SLO：吞吐保持率、p99、内存上限、审计完整性
go test -run TestSlowDestinationSLA -v ./...

# 微基准
go test -bench BenchmarkMixedWorkload -benchmem ./...

# 演示在线切换
go run ./cmd/isodemo
```

## 用法

```go
logger := logiso.New(sink, logiso.Config{
    TotalMemoryBytes: logiso.DefaultTotalMemoryBytes, // 256 MiB
    AuditMemoryBytes: logiso.DefaultAuditMemoryBytes, // 64 MiB
})
defer logger.Close()

logger.Debug("low-level", nil)          // 压力下可能返回 false（丢弃）
logger.Audit("money movement", fields)  // 永不丢弃，必要时背压
logger.SwitchSink(newSink)              // 在线无损切换
```
