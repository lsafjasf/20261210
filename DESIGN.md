# 设计说明

## 目标

码表加载失败必须可解释：调用方需要知道加载在哪一项停止、哪两个码字发生
前缀冲突，而不是只得到布尔失败。合法位流必须逐符号还原；截断、CRC 或
魔数异常必须给出稳定定位，并且异常处理不能线性扫描无关的大输入。

## 码表模型与校验

`CodeTable` 接受 `(symbol, code)` 条目、映射或对象。码字统一规范成
MSB-first 的 `0/1` 字符串。加载过程按输入顺序构建二叉 Trie：

1. 条目容器或码字语法出错：`INVALID_CODEWORD_SYNTAX`，停在该条目。
2. 符号已在更早条目出现：`DUPLICATE_SYMBOL`，冲突指向首次出现位置。
3. 新码字与已有码字完全相同，或一方是另一方前缀：
   `CODEWORD_CONFLICT`。`stop` 指新条目，`conflict` 指已有条目；
   `details.common_path` 给出公共前缀。
4. 所有条目插入后，从根做确定性 DFS。任何非叶节点缺少一个分支时，
   缺失分支路径即 `INCOMPLETE_CODE_TABLE` 的 `stop.path` 与
   `conflict.path`。

检查与输入顺序无关：先插入短码再插入长码、或反过来，都能识别同一冲突。
完整树检查可在加载阶段一次性结束，因此坏表不会进入部分可用状态。

默认 `require_complete=True`。确实允许未使用分支的调用方可显式传
`require_complete=False`。

## 诊断数据

`DiagnosticLocation` 不假定定位只有一种单位：

- `entry`：码表条目下标，保留到表尾后缺失位置；
- `bit_offset`：载荷/帧中的零基位偏移；
- `path`：Trie 中的 MSB-first 路径；
- `code`：调用方给出的原始拼写（可用时）。

异常和 `TableReport` 都调用同一个 `Diagnostic.as_dict()`，因此 CLI 的
JSON 与 Python API 的字段不会漂移。

## 位流解码

符号按 MSB-first 写入。编码器维护位累加器，只在满 8 位时写出；解码器
沿预构建的 Trie 子节点数组移动，命中终端后输出符号。固定 8 位且符号
恰为字节值的表走恒等快路径，载荷可零重解释输出。

帧头记录 `symbol_count`，所以末尾补齐位不会产生额外符号。解码到载荷
末尾仍未完成当前码字时，`TRUNCATED_CODE` 的 `bit_offset` 是载荷末尾，
`details.codeword_start` 是该码字起始位，便于区分“最后符号不完整”与
“更早的非法分支”。Trie 上不存在的分支返回 `INVALID_BITSTREAM`。

## 帧格式与校验

```text
offset  size  field
0       4     magic = "BCT1"
4       1     version = 1
5       1     flags（bit0 = 有载荷 CRC）
6       2     header_len = 20
8       4     symbol_count
12      4     payload_len
16      4     CRC32(header[0:16])
20      N     payload
20+N    4     CRC32(payload)
```

解析顺序为魔数、头部长度、头部 CRC、载荷长度、载荷 CRC。CRC 失败时不
尝试解码载荷，因此损坏内容不会产生部分合法输出。头部 CRC 字段固定停在
第 128 位；载荷 CRC 字段停在载荷末尾。CLI 在 CRC 失败时退出码为 2。

## 流式与内存

`iter_decode_payload()` 按块产出符号，`iter_decode_frame()` 在 CRC
验证后直接转交同一个迭代器。CLI 使用 `memoryview` 引用帧内载荷而不复制
整块，再逐块写输出文件。16M 符号探针只保留输入帧和当前输出块，峰值远
低于 128 MiB。

## 性能取舍

诊断信息只在码表加载时构建，解码热路径使用数组 Trie 或固定长度查找表，
不检查符号名称、不解析字符串。验收中的基线为逐位字符串字典匹配；诊断
实现明显快于基线，因而 85% 吞吐下限有充分余量。固定 8 位恒等表进一步
把常规字节流解码降为顺序内存输出。
