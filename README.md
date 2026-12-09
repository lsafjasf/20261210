# 20261210

Repository initialized for 20261210.

# 执行引擎：线程血缘归属视图 + 按所有权退役

一个用 Go 实现的有界执行引擎。所有执行单元（goroutine）必须显式归属到
已注册的 owner，支持 owner → unit → 子 unit 的血缘查询，并能按所有权整体
退役（retire），使在途单元成为可识别、可度量、有界回收的孤儿。

## 设计要点

- **强制归属，构造上杜绝游离线程**：`RegisterOwner` 之后才能 `Submit`，
  未注册或已退役的 owner 一律拒绝，因此不存在“无主”执行单元。
- **血缘视图**：`LineageSnapshot()` 返回 owner 分组、父子嵌套的树形快照，
  含每个单元的状态（pending/running/orphan/done）、存活时间与孤儿标记，
  并直接给出 `detached_threads`（无主单元数，恒为 0）。
- **按所有权退役**：`RetireOwner(id)` 取消该 owner 的 context，其下所有在途
  单元立刻转为 `orphan`；排队中尚未运行的孤儿不会执行业务逻辑，直接终止。
- **有界回收**：reaper 为每个孤儿登记 `orphanAt + grace` 截止期。
  `ReapGrace` 配置上限强制为 30s（`Config.Validate`），即“回收可延后 30 秒”。
  配合取消信号的协作式工作单元通常在毫秒级退出；忽略取消而超期的单元会被
  显式计入 `stuck_units` / `reap_deadline_missed`，不会静默泄漏。
- **有界资源**：固定大小 worker 池 + 有界队列，背压时可选择非阻塞拒绝
  （`ErrRejected`）或调用方内联执行，杜绝 goroutine 无界增长。

## 关键 API（`pkg/engine`）

- `New(Config{Workers, QueueDepth, ReapInterval, ReapGrace, InlineOnSaturate})`
- `RegisterOwner(id)` / `RetireOwner(id)` / `Shutdown()`
- `Submit(ctx, SubmitOptions{OwnerID, ParentID, Name, Kind}, fn, block)`
- `Spawn(ctx, parentUnit, name, fn, block)`：同 owner 内创建血缘子单元
- `LineageSnapshot()`：线程归属树形视图
- `Snapshot()`：计数器 + 请求/回收延迟分位数（p99）
- `AdminHandler()`：HTTP 暴露 `/lineage`、`/stats`、`POST /owners/{id}/retire`

延迟直方图采用固定桶，内存占用与请求量无关；请求与长驻单元分桶统计，
长驻单元不污染请求 p99。

## 目录

- `pkg/engine/`：引擎核心（提交、退役、reaper、血缘、指标、HTTP 管理端）
- `cmd/demo/`：HTTP 演示，可直接 curl 观察血缘与退役
- `cmd/stress/`：高压测试与 SLO 断言程序

## 运行

```bash
# 单元测试（含竞态检测）
go test ./... -race

# HTTP 演示
go run ./cmd/demo
curl -s localhost:8080/lineage | jq
curl -s -XPOST localhost:8080/owners/tenant-a/retire
curl -s localhost:8080/stats | jq

# 高压 SLO 测试（默认 15s，可调参）
go run ./cmd/stress -duration 15s -rps 8000 -owners 60 -workers 320 -queue 8192
```

## SLO 判定（`cmd/stress`）

程序在持续请求负载下高频轮换退役 owner 制造真实孤儿，结算后断言：

| 指标 | 阈值 | 实测（15s/8000rps） |
| --- | --- | --- |
| 脱离归属线程 `detached_threads` | 0 | 0 |
| 负载后 CPU | ≤ 基线 110% | 个位数百分比 |
| 请求 p99 | ≤ 200 ms | ~10–20 ms |
| 孤儿回收最大延迟 | ≤ 30 s | < 1 ms |
| 内存峰值 RSS | ≤ 256 MB | < 20 MB |

任一 SLO 不达标进程以非零码退出。CPU/RSS 通过 `/proc/self/stat` 采样，
p99 来自固定桶直方图 CDF 估算。
