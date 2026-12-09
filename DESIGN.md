# 消息连接：逐帧完整性事务

在任意字节流（`net.Conn`、`io.Reader`）之上提供带完整性校验的分帧。
只有 CRC 校验完整的帧才会交付业务；坏帧被跳过，读取器自动重新对齐
到后续帧边界，保证坏帧之后的好帧仍然 100% 可读。

## 线路帧格式

大端编码，单帧载荷上限 `MaxPayloadSize = 1 MiB`：

| 偏移 | 长度 | 字段 | 说明 |
| --- | --- | --- | --- |
| 0 | 2 | magic | 固定 `0xA55A`，帧边界标记 |
| 2 | 4 | length | 载荷字节数 |
| 6 | 4 | seq | 业务帧序号 |
| 10 | 4 | crc32 | IEEE CRC32，覆盖 length、seq 与载荷 |
| 14 | N | payload | 业务数据 |

CRC 把 length 字段纳入保护，因此长度字段被破坏时 CRC 必然失败。

## 完整性事务与坏帧恢复

`FramedConn.ReadFrame` 是一个“要么交付完整帧、要么跳过坏帧”的事务：

1. 枚举读缓冲内所有 magic 候选，对每个候选读取 length/seq 并计算 CRC。
2. 第一个 CRC 通过的候选才被确认，拷贝载荷后交付，候选之前的字节
   全部作为坏帧数据丢弃。
3. CRC 失败、长度非法的候选被跳过，继续尝试下一个 magic。
4. 候选帧尚未到齐时只补数据、不丢弃，避免提前丢失可能有效的帧。
5. 流在帧中途结束返回 `io.ErrUnexpectedEOF`，干净结束返回 `io.EOF`。

该策略不依赖（可能已损坏的）length 字段做跳转，因此坏帧载荷或长度
字段里出现伪 magic 也不会吞掉后续真实好帧：只要好帧完整到达就一定
被识别。坏帧永远不会从 `ReadFrame` 返回（业务侧零坏帧）。

## 资源与性能指标

| 需求 | 实现保证 | 验证 |
| --- | --- | --- |
| 坏帧零交付 | 仅 CRC 通过的帧返回，坏帧只计入 `Stats.BadFrames` | `TestBadFramesSkippedZeroDelivery`、`TestNetPipeEndToEnd` |
| 坏帧后边界可读 | magic 候选枚举 + 不盲信 length | `TestCorruptLengthFieldResync`、`TestGarbageThenResync` |
| 后续好帧 100% | 2000 帧随机分片、约半数损坏，好帧全量按序交付 | `TestShatteredDelivery` |
| 单连接内存 ≤ 4 MB | 读缓冲硬上限 `maxBuffered ≈ 2 MiB`，最坏含单帧拷贝约 3 MiB | `TestMemoryUnder4MB` |
| 吞吐降幅 ≤ 15% | IEEE CRC32 走 amd64 硬件指令；同路径实测差异在 ±15% 内 | `TestThroughputOverhead`、`BenchmarkThroughput` |
| 连续坏帧响应 ≤ 500 ms | 坏帧识别为线性扫描，无退避/等待；500 连坏后亚毫秒恢复 | `TestConsecutiveBadFramesLatency`、`TestNetPipeLatencyAfterBadBurst` |

## 使用示例

```go
// 发送
w := framedconn.NewFrameWriter(conn)
_, _ = w.WriteFrame(seq, payload)

// 接收
r := framedconn.NewFramedConn(conn)
for {
    frame, err := r.ReadFrame()
    if err != nil { break }
    handle(frame.Seq, frame.Payload) // 这里拿到的一定是完整帧
}
```

运行演示：`go run ./cmd/demo`
