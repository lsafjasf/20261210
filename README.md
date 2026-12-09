# rlebudget — 逐流预算游程压缩

本仓库为“游程压缩样本增加逐流预算模式”的纯 Python 标准库实现。每个 RLE
流在解码时绑定独立的 `StreamBudget`，同时限制：

- `max_expansion_ratio`：`解码字节数 / 编码字节数` 的扩张倍率；
- `max_terminator_length`：流尾连续 `0x00` 终止标记长度。

合法流逐字节还原率与预算越界识别率均由确定性战役验证为 100%；120 MiB
解压输出的流式探针峰值 RSS 约 19–20 MiB（门限 128 MiB），预算解码相对
无预算基线的最佳耗时比约 1.22–1.34x（门限 1.4x），最大单流耗时约
150–160 ms（门限 500 ms）。

## 线路格式

原始预算 RLE 样本由若干两字节记录和一个终止运行组成：

```text
record* := count(u8, 1..=255) symbol(u8)
terminal := 0x00 * terminator_length
```

- 相同字节的连续游程按最多 255 切分；长游程会编码成多条记录，因此单次
  sink 写出最多重复 255 字节，不会构造超大临时块。
- 规范编码器只写一个 `0x00` 终止标记；测试和对抗样本可显式生成多个连续
  终止标记，用于验证 `max_terminator_length`。
- 第一个 `0x00` 位于 count 位置即进入终止阶段；其后的连续零字节计入
  `terminator_length`。终止零运行后若还有非零字节，返回
  `RLE_MALFORMED` 并给出稳定偏移。
- 倍率使用精确有理数比较。`1.4` 按十进制字符串规范化为 `7/5`，也支持
  `(numerator, denominator)` 或 `Fraction`。

## 快速开始

无需第三方依赖，Python 3.10+：

```python
from rlebudget import StreamBudget, decode_rle, encode_rle

raw = b"aaaaabbbbb" * 1000
wire = encode_rle(raw)
budget = StreamBudget(
    max_expansion_ratio=128,
    max_terminator_length=1,
)
assert decode_rle(wire, budget) == raw
```

预算越界时抛出 `BudgetExceededError`，其 `reason` 为
`expansion_ratio` 或 `terminator_length`，并携带 `actual`、`limit`、
`offset` 和稳定错误码：

```python
from rlebudget import BudgetExceededError

hostile = encode_rle(b"A" * 100_000)
try:
    decode_rle(hostile, StreamBudget(max_expansion_ratio=64,
                                    max_terminator_length=1))
except BudgetExceededError as error:
    print(error.code, error.reason, error.offset)
    # BUDGET_EXPANSION_RATIO_EXCEEDED expansion_ratio <offset>
```

大文件不要使用返回 `bytes` 的便捷 API；使用 sink 或文件入口，输出不会整体
驻留内存：

```python
from rlebudget import ChecksumSink, StreamBudget, decode_file

sink = ChecksumSink()
stats = decode_file("sample.rle", StreamBudget(128, 16), sink)
print(stats, f"{sink.crc32:08x}")
```

任意分块等价于整块解码：

```python
from rlebudget import BytesSink, StreamBudget, decode_chunks

chunks = [wire[i:i + 37] for i in range(0, len(wire), 37)]
sink = BytesSink()
stats = decode_chunks(chunks, StreamBudget(128, 1), sink,
                      compressed_size=len(wire))
assert sink.value == raw
```

## 命令行

```bash
python3 -m rlebudget encode input.bin sample.rle \
  --terminator-length 1 --max-run 255

python3 -m rlebudget check sample.rle \
  --max-expansion-ratio 128 --max-terminator-length 1

python3 -m rlebudget decode sample.rle output.bin \
  --max-expansion-ratio 128 --max-terminator-length 1
```

`check` 成功输出 JSON；预算越界以退出码 `2` 返回结构化错误，格式错误以
退出码 `1` 返回。`decode` 先写同目录临时文件，成功后原子替换输出，避免
预算失败时留下被误认为完整结果的文件。

## 测试与验收

```bash
python3 -m unittest discover -s tests -t . -v
python3 examples/demo.py
python3 benchmarks/acceptance.py --repeats 5 \
  --report benchmarks/acceptance-report.json
```

验收脚本执行：

- 100 条确定性合法流：随机/边界游程、全字节表、空流、零字节长游程和多种
  终止长度，要求逐字节还原；
- 100 条预算越界流：50 条扩张倍率越界、50 条连续终止长度越界，要求全部
  抛出正确分类的 `BudgetExceededError`；
- 16 MiB 全零终止洪泛：预算上限为 8 时必须在第 9 个终止标记早停，
  而不是扫描完整攻击流；
- 120 MiB 单流规模：仅约 0.99 MiB 编码输入，使用 `ChecksumSink` 增量
  CRC 验证完整还原，并在独立子进程中测量 `ru_maxrss`；
- 无预算基线与预算解码交替计时，取 best-of-5 计算倍率；
- 门限为内存 `<= 128 MiB`、耗时倍率 `<= 1.4`、任一单流 `<= 500 ms`。

更详细的设计、正确性论证和测量口径见 [DESIGN.md](DESIGN.md)。
