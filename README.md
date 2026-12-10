# snapstore

`snapstore` 是一个纯 Go 标准库实现的热点键 MVCC 存储服务，面向“持续写入、快照扫描与压缩交错”的场景。一次快照读取固定在创建时的全局版本号；快照内的单键读取和全量扫描都只返回该版本可见的一条记录。

## 核心语义

- 每次写入分配单调递增的全局序列，并在键级锁内发布不可变版本节点。
- 快照保存固定 `sequence` 和最长 30 秒的租约；请求更大的 TTL 或服务端配置超过 30 秒时都会封顶到 30 秒。
- 扫描按 key 排序，每个键最多解析一个可见版本；压缩只删除不被最老活跃快照需要的旧链尾，并保留快照锚点。
- 写路径不执行同步全量压缩；压缩按分片键逐键加短锁，不持有全局写锁，因此压缩期间其他键和热点键的新写入不会全局停止。
- 快照对象带读引用计数；过期或关闭后不再接受新读，正在进行的短读不会被压缩破坏。
- 版本内存按 key/value 长度加固定节点开销记账；达到上限时优先由显式/后台压缩回收，仍不足则返回 `507 memory_limit`。

## 目录

- `store/store.go`：DB、64 个哈希分片、键入口、序列、写路径和后台清理。
- `store/version.go`：不可变版本链、版本查找和大小估算。
- `store/snapshot.go`：快照租约、TTL 封顶、注册表、读引用和压缩水位。
- `store/operations.go`：当前读、快照读、范围/前缀/limit 扫描。
- `store/compact.go`：串行压缩、锚点保留和旧版本回收。
- `api/server.go`、`api/handlers.go`：HTTP/JSON 协议、响应头和错误映射。
- `cmd/snapstore/main.go`：命令行参数、HTTP 服务和优雅退出。
- `scripts/acceptance.py`：500 个扫描键加 `hot` 热点键的端到端门禁。
- `store/*_test.go`、`api/server_test.go`：语义、并发、race 和 HTTP 生命周期测试。

## 构建与运行

```bash
go test ./...
go test -race ./...
go vet ./...
go build -o snapstore ./cmd/snapstore

./snapstore \
  -addr 127.0.0.1:48879 \
  -snapshot-ttl 30s \
  -memory 134217728 \
  -shards 64
```

## HTTP 接口

- `PUT /v1/key/{key}`：请求体为原始 value，返回 `{key,value_base64,sequence}` 和 `X-Key-Sequence`。
- `GET /v1/key/{key}`：读取当前值；删除标记或键不存在返回 404。
- `DELETE /v1/key/{key}`：写入删除标记；对不存在的键也会生成一个删除版本。
- `POST /v1/snapshots?ttl=30s`：创建快照，返回 `id`、`snapshot_id`、`sequence`、时间和 `ttl_seconds`；最大 TTL 为 30。
- `GET /v1/snapshots/{id}`：查询快照信息；过期或关闭返回 404。
- `POST /v1/snapshots/{id}/close`、`POST /v1/snapshots/{id}/expire`：关闭或提前过期快照。
- `GET /v1/snapshots/{id}/key/{key}`：读取快照固定版本，响应带 `X-Snapshot-Sequence` 和 `X-Key-Sequence`。
- `GET /v1/snapshots/{id}/scan?start=&end=&prefix=&limit=`：按 key 升序扫描；`start` 包含、`end` 不包含，`limit=0` 使用默认 10000。
- `POST /v1/compact`：执行一次压缩并返回 `GET /v1/stats` 同样的统计 JSON。
- `GET /v1/stats`、`GET /v1/health`：统计和健康检查。

## 验收

快速门禁：

```bash
python3 scripts/acceptance.py --quick
```

完整负载：

```bash
python3 scripts/acceptance.py
```

脚本会自动构建服务、选择本地端口、播种 500 个扫描键和一个热点键，然后在持续写入的同时运行快照读取、一致性扫描和压缩线程。报告写入 `artifacts/snapshot-acceptance-quick.json` 或 `artifacts/snapshot-acceptance.json`，服务日志写入 `artifacts/snapshot-acceptance-server.log`。

最近一次本机验证中，快速门禁全部通过：`p99_ms=3.264`、`write_throughput_ratio=0.855`、RSS 增长 `2.32 MiB`，重复/版本/计数错误均为 0；完整负载同样全部通过：`p99_ms=3.235`、`write_throughput_ratio=0.875`、RSS 增长 `4.90 MiB`。Go 普通测试、`-race` 和 `go vet` 均通过。
