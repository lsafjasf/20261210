# rangeconverge

一个以 Go 实现的跨层范围删除可见性收敛引擎。扫描开始时固定一次全局删除边界视图，
memtable、所有 SST 和压缩过程都使用同一视图；重启、压缩和扫描交错时不会出现某个键
“半删除”或重复返回。

## 核心保证

- 每次范围删除产生单调递增的 `Boundary.Seq`，并先追加到 `boundaries.jsonl` 后返回。
- 记录仅在 `entry.Seq <= boundary.Seq` 且键落在范围内时被隐藏；删除边界之后的新写入仍可见。
- 单次扫描在任何层读取前固定 `BoundaryView`，不再观察之后提交的边界。
- 合并扫描按 key 归并所有层，同 key 只取最大 `Seq`，因此逻辑键不会重复。
- 压缩复用同一套合并与边界过滤，不会把旧边界之外的版本重新暴露出来。
- 旧 SST 使用引用计数；正在扫描的表会等到扫描结束才 unlink，替换 manifest 后才删除。

## 实现结构

- `boundary.go`：不可变扫描视图、边界覆盖判断和全局边界集合。
- `boundary_log.go`：逐条 fsync 的边界日志，重启时完整恢复。
- `wal.go`：带 CRC32 的批量 WAL，只回放完整有效前缀，尾部撕裂帧会被忽略。
- `table.go`：不可变 SST，逐记录 CRC 校验、mmap 读取和原子 rename 发布。
- `engine.go`：提交序列、manifest、自动落盘、关闭排空和重启恢复。
- `scan.go`：多路归并、版本折叠、墓碑过滤和同一扫描边界视图。
- `compaction.go`：memtable 落地与所有 SST 收敛为单表。
- `handle.go`：将扫描与 `Restart` 切换隔离；切换期间旧引擎返回 `ErrClosed`。
- `delay.go`：十分钟可延迟策略和最小表数量门禁。

memtable 达到 10 万条时自动落盘，百万键装载不需要全部驻留内存。`PutMany` 内部按
1 万条一个 WAL 批次提交，序列号保持连续。

## API

```go
engine, err := rangeconverge.Open("./data")
if err != nil {
    return err
}
defer engine.Close()

err = engine.PutMany([]rangeconverge.Put{
    {Key: []byte("user-0001"), Value: []byte("alice")},
    {Key: []byte("user-0002"), Value: []byte("bob")},
})

boundary, err := engine.DeleteRange(
    []byte("user-0100"),
    []byte("user-0200"),
)

view, err := engine.ScanStreamView(
    rangeconverge.ScanOptions{},
    func(row rangeconverge.ScanRow, view rangeconverge.BoundaryView) error {
        // row 与 view 属于同一次扫描快照。
        return nil
    },
)

_, err = engine.Compact()
```

需要并发执行 `Restart` 时使用 `OpenHandle`：

```go
handle, err := rangeconverge.OpenHandle("./data")
if err != nil {
    return err
}
defer handle.Close()

if err := handle.Restart(); err != nil {
    return err
}
```

`ScanStream` 是只接收 `ScanRow` 的兼容入口；`ScanStreamView` 额外把本次固定视图传给
回调，适合做可见性断言。`ScanOptions{Start, End, Limit}` 使用半开区间 `[Start, End)`。

## 验收

```bash
go test -count=1 ./...
go test -race -count=1 .

go run ./cmd/rangeaccept \
  --quick \
  --data-dir .acceptance-quick \
  --output artifacts/range-delete-acceptance-quick.json

go run ./cmd/rangeaccept \
  --data-dir .acceptance-run \
  --output artifacts/range-delete-acceptance.json
```

当前机器上的完整验收结果：

- 6 个混沌 trial：4533 次扫描、54 次重启、74 次压缩；可见性错误 0、重复键 0、恢复错误 0。
- 百万键全扫描 `126.54 ms`，远低于 `120 s` 上限。
- 删除 40%–60% 后返回 80 万键，指纹与 oracle 一致。
- 101 次并发压缩下扫描 `p50=61.308 ms`、`p95=108.273 ms`、`p99=125.529 ms`，上限 `300 ms`。
- 峰值 RSS `284.63 MiB`，低于 `512 MiB`。
- 压缩在 `9m59s` 不到期、`10m` 到期，最小表数量门禁有效。

详细设计和不变量见 `DESIGN.md`。
