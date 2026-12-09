# 连续报文流式解包器

面向字节流（TCP / 串口 / 文件分片）的确定性帧解包库，提供长度一致性校验、
剩余字节归属判定，并对粘连、截断和长度漂移样本给出精确定位。

## 帧格式

小端序，单帧最大 65537 字节：

```
+--------+--------+----------+----------+-------------+
| magic0 | magic1 | len_lo   | len_hi   | payload[len]| crc32c (LE) |
| 0x55   | 0xAA   | 2 bytes  | 2 bytes  | len bytes   | 4 bytes     |
+--------+--------+----------+----------+-------------+-------------+
```

- `len` 为负载字节数，上限 `UNP_MAX_PAYLOAD = 65531`。
- 校验值为 CRC-32C（Castagnoli），覆盖魔数、长度与负载。
- x86/x86-64 上自动使用 SSE4.2 硬件指令，其它平台回退 slice-by-8 软件表。

## 错误模型

`unpacker_next` / `unpacker_next_view` 返回状态码，并通过 `frame_offset`
报告错误在流中的绝对字节偏移：

- `UNP_OK`：完整合法帧，输出负载与帧偏移。
- `UNP_NEED_MORE`：数据不足，保留现场等待后续喂入。
- `UNP_EMAGIC`：帧外垃圾字节，跳过并定位区间。
- `UNP_ELEN`：声明长度超过协议上限（长度漂移的确定性非法情形）。
- `UNP_ECRC`：CRC 不匹配，覆盖负载损坏或范围内长度漂移。
- `UNP_ETRUNC`：流结束时仍有不完整帧。
- `UNP_ESIZE`：输出缓冲不足。

再同步优先在声明帧边界之后用“魔数 + 长度 + CRC”完整验证寻找下一合法帧，
避免帧内偶然假魔数导致的后续记录误读；数据不足时延迟确认，保证一次性
喂入与任意分片喂入产生完全一致的事件序列。

## API 摘要

```c
unpacker_t u;
unpacker_init(&u, 0);                 /* 0 表示使用协议最大帧长 */
unpacker_feed(&u, chunk, chunk_len);  /* 可多次喂入，内部自动压缩 */

const uint8_t *payload;
size_t len;
uint64_t offset;
int rc = unpacker_next_view(&u, &payload, &len, &offset);
/* 需要独立副本时改用 unpacker_next 拷贝到自有缓冲 */

uint64_t tail;
if (unpacker_finish(&u, &tail) == UNP_ETRUNC) { /* tail 为残留偏移 */ }
unpacker_free(&u);
```

零拷贝视图指向内部缓冲，在下一次 `feed` 或 `next` 前有效。

## 目录

- `include/unpacker.h`：公开接口与常量。
- `src/unpacker.c`：缓冲管理、流式解析与再同步。
- `src/crc32.c`：CRC-32C 硬件 / 软件双实现。
- `tests/`：5 万样本事件级测试与截断重组试验。
- `bench/`：基线对比、校验开销与吞吐基准。

## 构建与验证

```
make test       # 5 万混合样本 + 2000 截断/重组试验
make bench      # 基线对比与校验开销
make sanitize   # AddressSanitizer + UndefinedBehaviorSanitizer
```

## 验收结果

- 5 万样本（合法、CRC 损坏、超限长度、范围内漂移、垃圾段混合）在一次性
  喂入与随机分片喂入两种模式下，错误类型、偏移、事件序列 100% 匹配，
  越界访问与后续记录误读均为零（ASan/UBSan 干净）。
- 2000 个截断点试验全部正确报告 `ETRUNC`，补齐字节后可无损重组。
- 20 万帧基准（3 预热 + 12 测量轮，best-of）：合法帧成功率 100%，
  吞吐保持在基线约 90%–115%（最差轮 ≥ 80%），校验开销通常 ≤ 15%，
  最佳值约 3%。
