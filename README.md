# rpath · 无预埋标记的运行态路径采样器

`rpath` 是一个 Linux/x86_64 运行态采样工具。它不需要目标程序插入探针、
依赖特定框架或重新编译，而是通过 `ptrace` 捕获二进制进程的系统调用
进出、线程和克隆事件，并用 `/proc/<pid>/maps`、ELF 符号表与有界栈扫描
重建“外部调用 → 调用栈归属 → 耗时占用”的可读路径。

## 能力与门禁

验收脚本 `scripts/acceptance.py` 使用普通 C 请求工作负载和 Go 单元测试，
在当前 WSL2/Linux 环境实测 12/12 项通过：

| 要求 | 实测结果 |
| --- | --- |
| 阻塞请求 10 秒内形成可读路径 | 12 个 50 ms 阻塞请求总采样墙钟约 0.63 s；增量报告首个有效文件约 0.12 s 落盘 |
| 覆盖率 100% | 12 次 `clock_nanosleep`、24 次文件打开/关闭、12 次读/写/删除均被捕获 |
| 采样自身 CPU ≤ 15% | 吞吐负载中的采样器平均 CPU 约 3.82% |
| 采样期吞吐 ≥ 基线 90% | 40 × 50 ms 请求的中位墙钟比值约 0.964（多次运行在 0.96–0.98） |
| 关闭后 RSS 偏差 ≤ 32 MB | 1 s 超时 detach 前后目标 RSS 均为 2.03125 MiB，偏差 0 MB；采样器 RSS 约 9.36 MiB |
| 并发安全 | `go test -race ./...` 通过 |
| 关闭语义 | 超时后 `PTRACE_DETACH`，目标继续运行，`TracerPid=0` |

完整机器可读结果由验收脚本写入
`artifacts/rpath-acceptance/acceptance-report.json`；本次提交保留一份
同内容副本 `docs/acceptance-report.json`。

## 构建与验收

需要 Go 1.24+（开发环境使用 Go 1.27）和 GCC；项目无第三方 Go 依赖。

```bash
go test ./...
go build -o rpath ./cmd/rpath
python3 scripts/acceptance.py
```

验收脚本会自行构建 `rpath` 和 `cmd/fixture/block_calls.c`，运行单元测试、
覆盖率、增量报告、吞吐、CPU/RSS 与 detach 检查；退出码为 0 当且仅当
全部门禁通过。

## 使用方式

启动并追踪一个新进程：

```bash
./rpath \
  -exe /path/to/service \
  -- --config /etc/service.yaml --workers 8 \
  -duration 10s \
  -report-interval 1s \
  -out artifacts/rpath
```

也可以用 `-args` 传空格分隔的参数，或附加到已有进程的全部线程：

```bash
./rpath -exe ./workload -args '--requests 100 --block-ms 20' -duration 0
./rpath -pid 12345 -duration 5s -out artifacts/rpath-pid
```

常用参数：

- `-duration`：采样时长；`0` 表示直到目标退出，默认 `10s`。
- `-report-interval`：增量写入 `profile.json`、`profile.folded`、
  `summary.txt` 的间隔，默认 `1s`。
- `-all-syscalls`：记录全部系统调用；默认只记录文件、网络、进程、时间、
  内存映射等外部调用集合。
- `-scan-stack`：强制启用有界栈扫描；帧指针链不足时也会自动回退到该扫描。
- `-max-frames`：每条路径保留的最大帧数，默认 32。
- `-json`、`-folded`、`-summary`、`-metrics`：覆盖默认输出路径。
- `-verbose`：输出 ptrace 事件诊断到 stderr。

Linux `ptrace_scope=1` 时，父进程可以追踪自己启动的子进程；附加非子进程
通常需要同一用户或 `CAP_SYS_PTRACE`。

## 输出格式

- `profile.json`：嵌套路径树。节点包含 `func`、`count`、`total_us`、
  `self_us` 和 `children`；叶子为 `syscall:<name>`，`self_us` 是该外部
  调用自身的累计耗时。
- `profile.folded`：折叠栈，每行是 `外层帧;...;内层帧;syscall:名称 次数`，
  可直接用于火焰图或路径聚合。
- `summary.txt`：中文可读报告，包括外部调用总数、按立即调用入口的归属
  （调用次数、总耗时、最大耗时）和按系统调用分类的耗时。
- `run-metrics.json`：采样原因、墙钟、事件数、线程数、目标/采样器 RSS、
  采样器 CPU 等指标。

符号化使用目标的 `/proc/<pid>/maps`、ELF `.symtab`/`.dynsym` 和模块
加载偏移；有符号时显示 `module!symbol+offset`，剥离符号的二进制显示
`module+offset` 或原始地址。

## 代码结构

- `cmd/rpath/main.go`：CLI、周期报告、信号/超时和指标生命周期。
- `internal/rpath/tracer/`：ptrace 等待、系统调用进出配对、线程/克隆事件、
  帧指针链与有界栈回溯。
- `internal/rpath/symbols/`：进程映射和 ELF 符号解析。
- `internal/rpath/profile/`：路径树聚合、JSON/folded/summary 渲染和原子写入。
- `internal/rpath/syscall/`：x86_64 系统调用号、名称和默认外部调用集合。
- `cmd/fixture/block_calls.c`：无采样标记的确定性请求负载。
- `scripts/acceptance.py`：端到端门禁和 JSON 证据生成。

## 设计边界

ptrace 会在每个被记录的系统调用入口/出口停止目标；实现采用阻塞 `wait4`、
锁 OS 线程、入口处轻量栈读取和离线/报告期符号化，避免轮询带来的固定
延迟。对于系统调用极密集的负载，可使用默认外部调用集合或调整
`-max-frames`；阻塞型服务请求的耗时主要在内核等待，因此追踪开销相对
请求延迟很小。超时退出时采样器分离目标而不终止服务。
