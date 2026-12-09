# 严格 LEB128 变长整数编解码器

针对不可信输入的 64 位 LEB128（unsigned / signed）实现。核心目标：

- 合法值误差为零：解码结果与规范编码逐字节一致，并用标准库交叉验证。
- 非法输入拒绝率 100%：截断、溢出、超长（非规范）编码全部拒绝，并给出稳定的错误分类。
- 内存上限 64 MiB：解码过程零分配；流式接口的内存占用与输入长度无关；批量接口的分配只与显式上限有关。
- 吞吐可让位于安全：规范校验采用“解码后重新编码逐字节回比”，单值仍保持零分配、约 700–860 MB/s。

## 目录

- `leb128/`：编解码核心、错误类型与全部测试 / fuzz / 内存 / 基准。
- `cmd/varintdec/`：命令行工具，演示单值分类解码与流式批量解码。

## 安全不变量

解码器对每个输入依次执行三层检查，任何一层失败即拒绝：

1. 长度上限：任何值最多 `MaxLen = 10` 字节，第 11 个续接字节立即报 `ErrOverflow`，杜绝恶意超长输入把时间和内存拖垮。
2. 宽度结构：第 10 字节只允许承载最后 1 个负载位（无符号为 bit 63；有符号还要求是合法的全 0 / 全 1 符号扩展），且必须终止，否则报 `ErrOverflow`；输入在续接中途结束报 `ErrTruncated`。
3. 规范编码（canonical）：把解码出的值重新做最小编码，与原始输入逐字节比对，不一致即报 `ErrNonCanonical`。这统一拦截所有 overlong 形式，例如 `80 00`（填充的 0）、有符号的 `ff 7f`（填充的 -1）。

有符号整数使用算术右移完成符号扩展；64 位全部占满时直接按二进制补码解释。

## 错误分类

所有失败都包装且仅包装一个哨兵错误，可用 `errors.Is` 判定，不依赖字符串匹配：

| 哨兵 | 含义 |
| --- | --- |
| `ErrEmpty` | 没有任何字节可供解码 |
| `ErrTruncated` | 末字节仍要求续接，但输入已结束 |
| `ErrOverflow` | 超出 64 位宽度，或超过 10 字节上限，或第 10 字节非法 |
| `ErrNonCanonical` | 超长 / 非最小表示 |
| `ErrTooManyValues` | 批量解码超过调用方给定的值数量上限 |

批量与流式错误额外通过 `DecodeError{Offset, Err}` 给出出错值的字节偏移。

## 内存模型

- `DecodeUvarint` / `DecodeVarint`：单值解码零堆分配（基准实测 `0 allocs/op`），只使用固定 10 字节栈数组。
- `Reader`：固定 4 KiB 读缓冲 + 10 字节当前值，可解码任意长度输入而内存恒定。内存测试以 512 MiB 动态生成流（含周期性非规范零）验证，`HeapAlloc` 增长为 0 KiB，远低于 64 MiB。
- `BatchUvarint` / `BatchVarint`：结果切片容量严格等于调用方传入的 `maxValues`，与输入大小无关；超限返回 `ErrTooManyValues` 且分配不越界。需要无界输入时应使用 `Reader`。

## 验证与 fuzz

```bash
# 常规测试：边界往返、穷举 1–2 字节全部输入、标准库对照、批量、流式、内存
go test ./... -count=1

# 随机 fuzz（每项目标建议各跑 1–5 分钟）
go test ./leb128 -run '^$' -fuzz FuzzDecodeUvarint -fuzztime 60s
go test ./leb128 -run '^$' -fuzz FuzzDecodeVarint  -fuzztime 60s
go test ./leb128 -run '^$' -fuzz FuzzBitFlip       -fuzztime 60s
go test ./leb128 -run '^$' -fuzz FuzzBatch         -fuzztime 60s

# 内存上限与基准
go test ./leb128 -run Memory -v
go test ./leb128 -bench . -benchmem -run '^$'
```

Fuzz 覆盖的不变量：

- `FuzzDecodeUvarint` / `FuzzDecodeVarint`：任意随机字节，接受则重编码必须与输入前缀逐字节相同（零误差），拒绝则必须属于四类哨兵之一且消费 0 字节。
- `FuzzBitFlip`：对合法编码随机翻转最多 3 个位，验证不 panic、不静默截断，结果要么精确可往返，要么被分类拒绝。
- `FuzzBatch`：随机拼接流，接受即可完整重建输入；任何错误路径的切片容量都不超过上限。

## 命令行

```bash
go build -o varintdec ./cmd/varintdec

varintdec hex e58e26        # value=624485 bytes=3
varintdec hex -s 7f         # value=-1 bytes=1
varintdec hex 8000          # 退出码 1，stderr: error: non-canonical
varintdec hex 80            # error: truncated
varintdec stream < data.bin # 流式解码，结束输出 accepted/rejected 统计
```

## 环境备注

本机 `/tmp` 为 7.7 GiB tmpfs 且常被其他任务写满。若遇到 `no space left on device`，将 Go 临时与缓存目录指向工作盘即可：

```bash
export TMPDIR=$PWD/.cache/tmp GOCACHE=$PWD/.cache/gocache
mkdir -p "$TMPDIR" "$GOCACHE"
```
