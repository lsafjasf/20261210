# 设计说明：逐流预算 RLE

## 目标与范围

初始仓库没有既有 RLE 实现或固定线路契约，因此本交付定义一个最小、确定性、
可测试的 `rle-budget/1` 样本格式，并提供库、CLI、单元测试和验收基准。
实现只依赖 Python 标准库，支持 Python 3.10+。

需求中的两个预算维度被定义为明确、可判定的策略：

1. 扩张倍率：`decoded_bytes / encoded_bytes`。倍率阈值使用精确有理数，
   避免 `float` 边界误差。
2. 连续终止长度：流尾连续的 count 位置 `0x00` 标记数量。规范编码器产出
   一个标记；预算模式允许调用方为对抗样本设置更大的上限。

每个 `StreamBudget` 实例只服务一条流；解码器不保存跨流状态，因此多流
顺序或并发调用不会共享预算计数。

## 模块划分

- `rlebudget/errors.py`：稳定异常码、偏移和结构化 `BudgetViolation`。
- `rlebudget/budget.py`：`StreamBudget`、有理数归一化、输出上限和双阈值
  判定。
- `rlebudget/core.py`：`encode_rle`、整块 `decode_rle_to_sink`、便捷
  `decode_rle` 和统计信息。
- `rlebudget/sinks.py`：计数、字节收集、CRC-32 和文件输出 sink。
- `rlebudget/streaming.py`：任意分块状态机、`decode_chunks` 和
  `decode_file`。
- `rlebudget/cli.py` / `__main__.py`：`encode`、`decode`、`check`。
- `tests/`：15 个 `unittest` 用例，覆盖格式、边界、战役、终止洪泛、分块和文件。
- `benchmarks/campaign.py`：100+100 确定性对抗战役。
- `benchmarks/slo.py`：120 MiB 工作负载、基线计时和独立 RSS 探针。
- `benchmarks/acceptance.py`：统一门限与 JSON 报告。

## 线路语法与状态机

```text
stream   = record* terminal_run
record   = count byte, symbol byte
count    = 1..=255
terminal = 0x00 repeated terminator_length times
```

解码状态机先读 count：

- `count > 0`：必须再读一个 symbol；在向 sink 交付前检查累计输出是否超过
  倍率/绝对字节上限。通过后调用 `write_run(symbol, count)`。
- `count == 0`：进入终止阶段，向前统计连续零字节；每消费一个终止标记都
  检查 `terminator_length`。若零运行结束后仍有非零字节，报告
  `RLE_MALFORMED`；若输入在记录或终止前结束，报告 `RLE_TRUNCATED`。

把终止检查放在解析阶段而不是解码后扫描，可让超长终止运行在超过阈值的
第一个标记处立即失败，不会进入输出扩张路径。

## 正确性论证

编码器将输入划分为相同字节的极大游程，并在游程达到 255 时切分。每条输出
记录 `(n, v)` 恰好表示 `v` 连续出现 `n` 次；所有记录按原顺序拼接后与输入
一致，最后追加终止运行。因此合法规范流往返成立。

解码器对每条记录执行相同的计数复制语义，并只在预算通过后写入 sink。
归纳地，处理完前 `k` 条记录后，sink 收到的字节序列等于这些记录表示的
前缀；终止阶段不产生业务输出。完整解析成功时，`DecodeStats.decoded_bytes`
等于所有 count 之和，CRC sink 可在不保存明文的情况下校验 120 MiB 规模。

对于本语法，`k` 条正记录最多产生 `255k` 个输出字节，而编码长度至少为
`2k + 1`，所以倍率严格小于 `127.5`。验收合法流统一使用 `128` 倍率上限，
并把终止上限设为该样本实际终止长度（边界相等允许），因此 100 条合法流
不会被预算误拒。

越界战役中的倍率样本使用长同字节游程，其实际倍率约 127；阈值选自
`1..120`，解码会在累计输出超过
`floor(encoded_size * numerator / denominator)` 时抛出
`BUDGET_EXPANSION_RATIO_EXCEEDED`。终止样本把 `actual = limit + delta`
个零标记放在尾部，状态机在第 `limit + 1` 个标记处抛出
`BUDGET_TERMINATOR_LENGTH_EXCEEDED`。两类异常都保留 reason、actual、limit
和 offset，所以“识别率”不仅是布尔成功，还包括稳定分类。

## 内存与时间复杂度

- 时间：解析为 `O(n + m)`，其中 `n` 是编码字节数，`m` 是解码字节数；
  RLE 解码必须写出 `m` 个字节，但重复块由 C 级 `bytes * count` 和
  `write`/CRC 处理，单次块不超过 255 字节。
- 流式内存：`RleStreamDecoder` 的未完成缓冲最多保留一个不完整记录字节；
  `CountingSink`/`ChecksumSink` 只保存计数器和 CRC；`FileSink` 使用固定
  大小 Python 文件缓冲。内存与输出总长度无关。
- 便捷 `decode_rle` 会使用 `BytesSink` 收集结果，只适合调用方确认输出
  有界的场景；大样本和 SLO 测量使用流式 sink 或 `decode_file`。
- 120 MiB 输出对应约 0.99 MiB 编码输入、493,448 条记录。独立探针使用
  `ChecksumSink` 得到约 19 MiB 峰值 RSS，`/usr/bin/time -v` 交叉验证约
  19,104 KiB，远低于 128 MiB。

## 性能与 500 ms 口径

验收器还构造 16 MiB 全零终止洪泛，确认低预算在第 9 个标记处早停并在
500 ms 内返回分类错误。性能部分让无预算 `baseline_decode` 与带预算
`decode_rle_to_sink` 在同一
120 MiB 工作负载上交替执行 5 轮，取各自最佳耗时计算倍率。预算路径的额外
成本主要是每记录一次整数上限比较和启动时一次有理数 ceiling 计算；实测
best ratio 约 `1.22–1.34x`，低于 `1.4x`。

单流时限取预算计时数组的最大值和独立 CRC 探针耗时的最大值。当前机器
（20 核、共享运行多个反馈任务）上，CountingSink 单流约 48–52 ms，
ChecksumSink 完整 CRC 路径约 132–157 ms，均显著低于 500 ms。验收脚本在
任何门限失败时返回非零退出码，JSON 报告写入
`benchmarks/acceptance-report.json`。

## 复现实验

```bash
python3 -m unittest discover -s tests -t . -v
python3 benchmarks/campaign.py
python3 benchmarks/slo.py --memory-probe --output-mib 120
python3 benchmarks/acceptance.py --repeats 5 \
  --report benchmarks/acceptance-report.json
```

测试不依赖 pytest 或第三方包。若系统 `/tmp` 为容量受限 tmpfs，可设置
`TMPDIR=.tmp`；验收子进程也会把探针 `TMPDIR` 指向仓库内 `.tmp`。
