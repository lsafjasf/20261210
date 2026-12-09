# blockstream

支持边界恢复的流式分块压缩库（纯标准库，Python 3.10+）。

## 背景

压缩块中途重置时，旧解码器会把后续内容错位解码且不报错。本实现通过
**块边界恢复**解决：每个块独立可解码、带双层 CRC（头部 CRC + 线上负载
CRC），解码器只输出通过校验的块；遇到损坏/重置区域时重新同步到下一个
合法块头继续解码，每一个缺口都会显式报错。

## 保证

- **解压一致率 100%**：只有 CRC 校验通过的块才会写入输出，损坏区域的
  字节永远不会错位进入输出流。
- **内存有界**：峰值内存只与块大小有关，与文件长度无关（流式读写 +
  有界缓冲 + 损坏头长度上限）。
- **吞吐 ≥ 基线 80%**：基线为同等校验、无恢复机制的严格解码器；实测
  干净/受损流上恢复机制开销约 0–10%。
- **多次块重置**：校验失败后不信任损坏帧声明的长度，逐字节回退重扫，
  即使下一个合法块头位于损坏帧"声称的"负载内部也能找到。
- **中途取消**：`cancel()` 线程安全，解码器在下一个检查点抛出
  `Cancelled`，已写出的部分是合法前缀。
- **并发解压**：`decompress_many` 多流并行互不影响；
  `decompress_blocks_parallel` 单流块级并行、按序写出、在途块数有界。

## 块格式

```
MAGIC(4) version(1) flags(1) block_index(4) comp_len(4) raw_len(4)
header_crc32(4) payload(comp_len) payload_crc32(4)
```

`payload_crc32` 校验线上字节（压缩后），检测能力等价且可在解压前快速
失败；可压缩块的校验开销趋近于零。无法 deflate 的块以 RAW 标志原样
存储。头部 CRC 让重同步能区分真块头与损坏负载中的巧合字节。

## 用法

```python
import blockstream as bs

# 压缩
with open("out.blk", "wb") as f:
    bs.compress_file(open("big.bin", "rb"), f)

# 流式解压（恢复模式：跳过损坏块并记录错误）
stats = bs.decompress_file(open("out.blk", "rb"), open("big.out", "wb"))
print(stats.blocks_ok, stats.bytes_out, len(stats.errors))

# 严格模式：首个损坏处抛 CorruptBlockError
bs.decompress_file(src, dst, strict=True)

# 取消（可从任意线程调用）
dec = bs.BlockDecompressor(src, dst)
dec.cancel()

# 并发
bs.decompress_many([(src1, dst1), (src2, dst2)], workers=4)
bs.decompress_blocks_parallel(src, dst, workers=4)
```

## 测试

```
python3 -m unittest discover -s tests -t .
```

覆盖：随机数据往返一致性、位翻转/截断/垃圾插入/多次重置恢复、严格
模式、错误回调、中途取消（含重同步中与池化解码）、多流并发隔离、
池化与顺序输出一致、内存不随文件长度增长、吞吐 ≥ 基线 80%。
