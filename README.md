# 在线存储卷替换

这个仓库提供一个 Go 迁移引擎，用于在不中断业务写入的前提下，把在线存储卷从旧卷替换到新卷。

## 两种运行方式

| 模式 | 数据拷贝 | 迁移期读路径 | 适用场景 |
| --- | --- | --- | --- |
| `parallel` 双卷并行 | 后台按块顺序拷贝 | 始终读旧卷 | 后端可为双写提供足够带宽，切换前读延迟需要稳定 |
| `progressive` 渐进读取 | 后台按块拷贝；未拷贝块在首次读时按需提升 | 已拷贝块读新卷，其余读旧卷 | 新卷可逐步承接读流量，减少切换时的集中读压力 |

两种模式在切换前都对应用写入执行双写。`Write` 只有在旧卷和新卷都写成功后才会返回成功。

## 正确性协议

- **在线写入**：迁移期间应用读写必须通过 `Migrator.Read` / `Migrator.Write`。切换前成功返回的写已经同时落到新旧两卷。
- **块级互斥**：后台拷贝与应用双写使用同一组块锁，旧卷数据不会在拷贝后覆盖新写。
- **原子切换**：`Cutover` 先等待在途写，再同步目标卷，最后一次性把状态改为 `switched`。此后读写只走新卷。
- **15 秒边界**：`CutoverTimeout` 默认 15 秒；等待在途写和执行目标同步都计入该期限。超时不会切换，迁移保持 `migrating`，可修复后重试。
- **零错读**：切换后引擎不再读取旧卷；延迟清理关闭旧卷后，引擎读取仍只指向新卷。
- **失败安全**：拷贝或目标写入失败会将迁移标记为 `failed`，`Cutover` 拒绝执行，旧卷保持可读且不会被清理。

## 性能、保留与空间

- **吞吐下限**：设置 `BaselineBytesPerSecond` 后，后台拷贝带宽被限制在基线的 30%，为业务写入保留至少 70%。双写采用并发扇出，写延迟接近两卷中较慢的一侧。
- **旧卷保留**：`Retention` 默认 2 小时。保留期内旧卷不接收切换后的新写，仅供审计/回退取数，不由引擎读路径访问。
- **临时空间**：引擎直接拷贝到目标卷，不使用临时落盘文件，`TempBytes` 始终为 0。硬上限为 `MaxTempRatio = 20%`，即目标卷已用容量的五分之一；不在限制内分配暂存空间。

## 使用方式

```go
source, _ := volreplace.OpenFileVolume("/old/volume", size, false)
target, _ := volreplace.OpenFileVolume("/new/volume", size, true)

m, err := volreplace.NewMigrator(source, target, volreplace.Config{
    Mode:                   volreplace.ModeProgressive,
    BlockSize:              64 << 10,
    BaselineBytesPerSecond: observedWriteBPS,
    Retention:              2 * time.Hour,
    CutoverTimeout:         15 * time.Second,
})
if err != nil {
    return err
}

if err := m.Start(ctx); err != nil {
    return err
}

// 业务层从这里开始把块读写路由到 m.Read / m.Write。
// 可以并行安排以下调用：
if err := m.Wait(ctx); err != nil {
    return err
}
if err := m.Cutover(ctx); err != nil {
    return err
}
```

`Start` 返回后即可继续业务写入。`Wait` 只等待存量数据拷贝完成，不阻塞业务；`Cutover` 才执行控制面切换。自动清理默认关闭，可在配置中设置 `AutoCleanup: true`，或在保留期结束后显式调用 `Cleanup`。

## 验证

```bash
go test ./...
go test -race ./...
```

测试覆盖并发写入不丢、渐进读取按需提升、切换截止时间、延迟清理、目标故障阻止切换、吞吐预算和 20% 临时空间上限。
