# 20261210

二进制报文帧校验库，支持整报文区间冲突检测模式。

## 帧格式

`magic(2, A5 5A) | length(4, LE) | payload(length) | crc32(4)`，
CRC-32/IEEE 覆盖 magic、length 与 payload。

## 目录

- `src/frame_validate.h` / `src/frame_validate.c`：校验库（零堆分配）。
- `tests/`：单元、扫描器、单字节变异预言机、随机流模糊与吞吐基准。
- `docs/design.md`：联合判定谓词、区间定位与边界安全设计。

## 使用

```sh
make test       # 全部功能与模糊断言
make sanitize   # ASan + UBSan 边界安全
make bench      # 64 MiB 吞吐保持率（>=80%）与时间预算（+10%）
```

两种模式：

- `FV_MODE_FIELDWISE`：字段独立校验，吞吐基线。
- `FV_MODE_FULL_INTERVAL`：长度、校验和、载荷区间联合成立才接受，并通过
  `FvResult.err_begin/err_end` 返回精确错误字节区间。

关键 API：`fv_validate_frame`（单帧）、`fv_scan_stream`（流式重同步扫描，
拒绝候选仅前进 1 字节，不吞相邻报文）、`fv_encode_frame`（编码）。
