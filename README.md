# blockgate：二进制块完整性门禁

面向不可信二进制块的消费侧完整性实现。每个块只有在文件头、24 字节块帧头、
完整载荷 CRC32 和文件尾部全部验证通过后，才会交给业务处理。

## 核心保障

- 先读完整块并校验，再调用业务回调；坏块不会产生业务结果。
- 同时提供顺序读取 `read_consume` 与 mmap 扫描 `scan_consume` 两条消费路径。
- 错误位置稳定给出块序号、块帧起始偏移和载荷起始偏移。
- 逐块损坏测试覆盖 100 个块、两条路径，位置命中率 100%。
- 千块基准：读取吞吐为无门禁基线的 95.2%，扫描为 96.9%；
  总延迟分别增加 5.1% 和 3.2%，低于 15% 上限。
- 基准进程峰值 RSS 为 163.7 MB，低于 256 MB；单块大小硬上限为 64 MiB。

## 格式

| 区域 | 大小 | 完整性保护 |
| --- | ---: | --- |
| 文件头 | 12 B | 魔数、版本、文件头 CRC32 |
| 块帧头 | 24 B | 块序号、载荷长度、载荷 CRC32、帧头 CRC32 |
| 载荷 | 可变 | 载荷 CRC32 覆盖整块 |
| 文件尾 | 24 B | 块数、累计载荷字节、尾部 CRC32 |

帧头 CRC 在读取载荷长度前校验，因此长度字段损坏不会导致越界读取或错误跳块。
扫描器默认跳过载荷 CRC 失败的块并继续扫描，但不会回调坏块；帧结构错误会立即
停止，因为无法可靠定位下一帧。读取器默认 fail-fast，也可显式跳过坏载荷块。

## 使用

```python
from blockgate import BinaryBlockWriter, read_consume, scan_consume

with BinaryBlockWriter("blocks.bin") as writer:
    writer.add(b"first payload")
    writer.add(b"second payload")

# 读取路径：完整校验通过后按顺序回调
read_consume(
    "blocks.bin",
    lambda block: handle_business_block(block.payload),
)

# 扫描路径：mmap 扫描，坏载荷块被记录但不会进入业务
report = scan_consume(
    "blocks.bin",
    lambda block: handle_business_block(block.payload),
)
assert report.complete
```

错误位置口径：

- `error.offset`：失败块帧的精确起始字节偏移。
- `error.payload_offset`：失败块载荷的精确起始字节偏移。
- `error.block_index`：失败块序号。

## 验证

```bash
python3 -m unittest discover -s tests -v
python3 scripts/benchmark.py --report artifacts/blockgate-benchmark.json
python3 -m blockgate.cli blocks.bin --json
```

基准使用 1000 个 16 KiB 块；下游阶段按 4 字节小端记录解析并聚合。无门禁基线
使用相同 I/O、帧解析和下游处理，只省略完整性校验。基准逐轮交替运行两条路径，
以每对样本比值的中位数判定门禁。
