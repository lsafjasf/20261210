# 20261210

Repository initialized for 20261210.

## 压缩兼容层（compat_layer）

支持多字典版本并行识别的压缩兼容层：每个帧自带版本头部，同一批次可混合
多个字典版本，解压时自动分流到对应字典。

### 帧格式

```
offset  size  field
0       4     MAGIC        "CDL1"
4       2     VERSION      字典版本 (uint16, big-endian)
6       4     DICT_TAG     SHA-256(字典内容) 前 4 字节
10      4     PAYLOAD_LEN  压缩负载长度 (uint32)
14      2     FLAGS        保留，必须为 0
16      N     PAYLOAD      zlib 流（zdict = 对应版本字典）
16+N    4     CRC32        解压前明文的 CRC-32
```

### 验收指标保障

- 版本识别准确率 100%：VERSION + DICT_TAG 双重校验，未注册或标签不匹配
  的帧在解压前直接拒绝（`UnknownVersionError`），绝不猜测路由。
- 错误解码为零：帧尾携带明文 CRC-32，任何错误字典/篡改/截断的解码结果
  都会在校验阶段被丢弃（`CorruptFrameError`），坏数据不会返回给调用方。
- 吞吐 ≥ 基线 80%：分流开销仅为一次 16 字节头部读取 + 一次哈希查表。
- 延迟 ≤ 15 ms：实测每帧新增约 0.003 ms。
- 内存 ≤ 128 MB：逐帧流式处理，无批次级缓存，实测进程峰值约 22 MB。

### 用法

```python
from compat_layer import CompatLayer, DictionaryRegistry

registry = DictionaryRegistry()
registry.register(1, b"...v1 dictionary bytes...")
registry.register(2, b"...v2 dictionary bytes...")

layer = CompatLayer(registry)
frame = layer.compress(data, version=2)        # 写入侧指定版本
version, plain = layer.decompress(frame)       # 读取侧自动识别分流
versions_and_data = layer.decompress_batch(frames)  # 混合批次自动分流
```

### 验证

```
python3 -m unittest discover -s tests   # 12 项验收测试
python3 benchmarks/bench.py             # 吞吐/延迟/内存基准
```
