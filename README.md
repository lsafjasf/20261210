# 20261210

Repository initialized for 20261210.

## float_codec

位精确、跨平台的 IEEE-754 binary32 / binary64 编解码库（C11，无外部依赖）。

- 逐位保真：经 `memcpy` 重解释取原始位模式，保留 NaN 载荷、sNaN/qNaN、
  有符号零；规范小端线路格式，跨端序产出字节一致。
- 稳定分类：纯位运算区分 normal / zero / subnormal / infinity / qNaN /
  sNaN，不依赖任何浮点运算语义。
- 每值附加 4 字节标签（类别 + 符号 + CRC-32 校验和 + 帧魔数）。
- 批量缓冲受 256 MiB 上限约束，超限返回 `FC_ERR_LIMIT`。

### 构建与测试

```sh
make            # 构建库、全部测试与基准
make test       # 正确性 + 跨端序字节一致性
make bench      # 吞吐基准与门限判定
```

### 关键文件

- `include/float_codec.h`：公共 API、状态码与分类枚举
- `src/float_codec.c`：编解码、分类、CRC-32（硬件指令 + 标量回退）
- `tests/`：分类交叉校验、往返、线路字节、损坏检测、内存上限、跨端序
- `bench/`：吞吐门限基准与独立剖析
- `DESIGN.md`：格式、正确性论证与性能权衡（含 75% 门限的实测结论）
