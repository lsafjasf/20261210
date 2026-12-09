# endian-numeric

跨平台数值文件与内存映射读取器。文件只保存一份原始字节，读取方可以按本机序或
原始序取得数据块，不需要转存或改写整个文件。

## 快速开始

```python
import array

from endian_numeric import NumericReader, write_numeric

write_numeric(
    "samples.num",
    array.array("f", [1.5, -2.25, 3e10]),
    "f32",
    byte_order="big",
    shape=(3,),
    metadata={"units": "m/s"},
)

with NumericReader("samples.num", result_order="native") as reader:
    print(reader.metadata, reader.shape)
    print(reader.read(1))
    print(list(reader.read_slice()))

    original = reader.read_raw(0, 3, order="original")
    native = reader.read_raw(0, 3, order="native")
    del original, native
```

不支持第三方运行时依赖，要求 Python 3.11 及以上。

支持的 dtype：`u8`、`i8`、`u16`、`i16`、`u32`、`i32`、`u64`、`i64`、
`f16`、`f32`、`f64`。直接从源码测试：

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -v
PYTHONPATH=src python3 benchmarks/bench_endian_numeric.py --mb 64
```

## 字节序语义

`source_order` 决定磁盘字节如何解释：

- `"original"`（默认，也接受 `"auto"`）：使用文件头声明的原始序，数值语义正确。
- `"native"`：要求文件内容符合本机序；若与探测样本不符，立即抛出
  `ByteOrderMismatch`。
- `"little"` / `"big"`：调用方显式假设文件端序；错误假设同样立即失败。

`result_order` 决定 `read_raw()` 返回的原始字节视图：

- `"original"`：返回映射内当前范围的只读 `memoryview`，不复制整文件。
- `"native"`：仅把当前请求块换序为 `memoryview` 的 native 字节，文件不变。

`read()` 与 `read_slice()` 始终返回文件声明序对应的数值。换序只作用于请求范围，
不会预先生成整个文件的副本。

显式错误端序由受 CRC32 保护的文件头直接判定，因此与负载内容无关，识别率为
100%。写入器默认额外保存 4 个非对称探测样本；若负载中没有可区分值（例如全零），
`reader.order_verifiable` 为 `False`，用于提示诊断信息不足。

## 文件布局

```text
+------------------+  64-byte little-endian canonical header
| header           |  magic/version/dtype/file-order/count/CRC/layout
+------------------+
| probe table      |  offset + original-order sample bytes
+------------------+
| metadata JSON    |  shape + caller metadata
+------------------+
| alignment bytes  |
+------------------+
| payload          |  count * dtype-size, in declared file order
+------------------+
```

打开文件时只读取头部、探测表和元数据，并建立只读 `mmap`。负载 CRC32 可单独调用
`validate_payload()` 验证，不会拖慢普通加载。元数据缓存受 `cache_limit` 限制，
默认 64 MiB；超限时抛出 `MetadataTooLargeError`。

## 验收基准

基准创建两份 64 MiB、承载相同逻辑 `u64` 值的文件：一份本机序，一份相反序。批量
吞吐按“分块读取 + 归约”的端到端路径计时，随机读测 10,000 次标量访问。

| 指标 | 门槛 | 本机样例 |
| --- | ---: | ---: |
| 样本值误差 | 0 | 0 / 8,192 比较 |
| 错误端序识别率 | 100% | 200 / 200（单测） |
| 加载时间 | <= 3 s | < 0.001 s |
| 随机读 p99 增量 | <= 15 ms | < 0.001 ms |
| 元数据缓存 | <= 64 MiB | 163 B |
| 批量吞吐 | >= 基线 80% | 95.7% |

绝对数值随机器变化；脚本会在任一门槛失败时返回非零退出码。
