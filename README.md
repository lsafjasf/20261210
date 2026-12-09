# 20261210

Repository initialized for 20261210.

## 在线热补丁：双代并行 + 影子结果对照

零停服在线补丁框架（Go），支持双代并行、影子结果对照、原子主路径切换与
3 秒内回退。设计与 SLO 映射见 [DESIGN.md](DESIGN.md)，核心代码在 `hotpatch/`，
端到端演示在 `cmd/demo/`。

```bash
go test ./... -race
go run ./cmd/demo
```
