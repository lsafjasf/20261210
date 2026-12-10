# bitcodetable — 带诊断信息的码表加载与位流解码

`bitcodetable` 在加载 MSB-first 前缀码表时执行完整性与冲突检查。失败时
抛出稳定诊断，既指出加载停点，也指出冲突码字/条目；合法帧解码支持
流式输出、头部 CRC 与载荷 CRC。

## 快速开始

```python
from bitcodetable import CodeTable, CodeTableError, decode_frame, encode_frame

table = CodeTable([(0, "0"), (1, "10"), (2, "11")])
frame = encode_frame(table, bytes([0, 1, 2, 1, 0]))
assert decode_frame(frame, table) == bytes([0, 1, 2, 1, 0])
```

坏表不会静默生成部分可用表：

```python
from bitcodetable import CodeTable, CodeTableError

try:
    CodeTable([("A", "0"), ("B", "10"), ("C", "1")])
except CodeTableError as error:
    print(error.code)              # CODEWORD_CONFLICT
    print(error.stop.entry)        # 2：加载在第 2 项停下
    print(error.stop.path)         # "1"
    print(error.conflict.entry)    # 1：被冲突的已有条目
    print(error.conflict.path)     # "10"
```

不抛异常的检查入口返回 `TableReport`：

```python
from bitcodetable import inspect_code_table

report = inspect_code_table([("A", "00"), ("B", "01"), ("C", "10")])
assert not report.ok
print(report.code, report.stop.path, report.conflict.path)
# INCOMPLETE_CODE_TABLE 11 11
```

## 稳定诊断码

| 码 | 含义 | 停点/冲突 |
| --- | --- | --- |
| `EMPTY_TABLE` | 码表没有任何条目 | `stop.entry == 0` |
| `INCOMPLETE_CODE_TABLE` | 前缀树内部节点缺一个分支 | 两者均给出缺失路径 |
| `CODEWORD_CONFLICT` | 完全重复或互为前缀 | 停在新条目，冲突指向旧条目 |
| `INVALID_CODEWORD_SYNTAX` | 码字含非 `0/1` 字符或为空 | `stop.entry` 精确定位 |
| `DUPLICATE_SYMBOL` | 同一符号出现两次 | 冲突指向首次条目 |
| `TRUNCATED_CODE` | 载荷在码字中途结束 | `stop.bit_offset` 为结尾位 |
| `FRAME_HEADER_CRC_MISMATCH` | 16 字节头 CRC 不符 | `stop.bit_offset == 128` |
| `PAYLOAD_CRC_MISMATCH` | 载荷 CRC 不符 | 停在载荷末尾 |
| `BAD_FRAME_MAGIC` | 帧魔数不是 `BCT1` | `stop.bit_offset == 0` |

`DiagnosticLocation` 同时暴露 `entry`、`bit_offset`、`path`、`code`，因此
码表异常和位流异常可用同一套比较逻辑断言。

## 命令行

码表文件为 JSON：条目数组 `[symbol, code]`、对象数组或
`{"symbol": ..., "code": ...}` 均可。

```bash
bitcodetable inspect table.json
bitcodetable encode table.json input.bin frame.bin
bitcodetable decode table.json frame.bin output.bin

# 也支持显式旗标
bitcodetable decode --table table.json --input frame.bin --output output.bin
```

`inspect` 输出 JSON 报告，坏表退出码为 `2`。`decode` 在 CRC 失败时同样
以 `2` 退出，并把结构化诊断写到 stderr；成功时流式写输出文件，不保留
完整输出列表。

## 帧格式

```text
magic "BCT1" | version u8 | flags u8 | header_len u16
symbol_count u32 | payload_len u32 | header_crc u32
payload ...
payload_crc u32
```

所有整数为小端序，头部 CRC 覆盖前 16 字节，载荷 CRC 使用 CRC-32。位流
按 MSB-first 编码，尾部不足一字节时补零；帧头中的 `symbol_count` 使填充
位不会被误解成额外符号。详见 [DESIGN.md](DESIGN.md)。

## 验证

```bash
python3 -m unittest discover -s tests -t . -v
python3 benchmarks/acceptance.py --repeats 3 \
  --report .tmp/acceptance-report.json
```

验收脚本覆盖 90 条合法流（106,000 个符号）、75 个异常定位用例、
2,000,000 符号的基线/诊断吞吐对比，以及 16,000,000 符号的独立 CLI
内存探针。门限为：

- 合法流一致率 `100%`
- 异常错误码与停点/冲突定位准确率 `100%`
- 任一异常在 `2 s` 内结束
- 诊断吞吐不低于基线 `85%`
- 子进程峰值 RSS 不超过 `128 MiB`
