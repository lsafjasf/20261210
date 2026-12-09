# 20261210

消息连接逐帧完整性事务实现（Go）。

- 协议与恢复策略、指标验证见 `DESIGN.md`
- 核心实现：`frame.go`、`conn.go`、`writer.go`
- 运行测试：`go test ./...`
- 运行演示：`go run ./cmd/demo`

注：若系统 `/tmp` 不可写，可将 Go 缓存指向工作区，例如
`TMPDIR=$PWD/.cache/tmp GOCACHE=$PWD/.cache/gocache go test ./...`。
