package framedconn

import (
	"encoding/binary"
	"io"
)

const (
	readChunk = 1 << 16
	// 单连接缓冲上限：约 2 MiB，连同载荷拷贝远低于 4 MB 预算。
	// 合法单帧至多 HeaderSize+MaxPayloadSize，坏帧识别后立即丢弃，
	// 因此正常流量永远不会触达该上限。
	maxBuffered = 2 * (HeaderSize + MaxPayloadSize)
)

// Stats 反映单连接上的帧处理计数。
type Stats struct {
	GoodFrames   uint64 // 完整校验通过并交付业务的帧数
	BadFrames    uint64 // 校验失败/非法而被跳过的帧数
	Resyncs      uint64 // 丢弃字节重新寻找帧边界的次数
	DiscardBytes uint64 // 重同步过程中丢弃的字节数
	PeakBuffered int    // 读缓冲出现过的最大容量（字节）
}

// FramedConn 在任意字节流（net.Conn、io.Reader 等）之上提供逐帧
// 完整性事务：只有 CRC 校验完整的帧才会交付，坏帧被跳过且读取器会
// 自动重新定位到后续帧边界。
type FramedConn struct {
	r       io.Reader
	buf     []byte
	peakCap int
	// pendingErr 保存底层流在捎带数据时返回的错误（常见为 data+EOF），
	// 缓冲数据消化完后再向上返回。
	pendingErr error

	goodFrames   uint64
	badFrames    uint64
	resyncs      uint64
	discardBytes uint64
}

// NewFramedConn 包装一个字节流读取器。
func NewFramedConn(r io.Reader) *FramedConn {
	return &FramedConn{r: r}
}

// Stats 返回当前累计的处理统计。
func (c *FramedConn) Stats() Stats {
	return Stats{
		GoodFrames:   c.goodFrames,
		BadFrames:    c.badFrames,
		Resyncs:      c.resyncs,
		DiscardBytes: c.discardBytes,
		PeakBuffered: c.peakCap,
	}
}

// fill 从底层流再读一段数据；返回 error 时缓冲中仍保留已有字节。
func (c *FramedConn) fill() error {
	if c.pendingErr != nil {
		return c.pendingErr
	}
	if cap(c.buf) >= maxBuffered && len(c.buf) == cap(c.buf) {
		return io.ErrShortBuffer
	}
	target := cap(c.buf) + readChunk
	if target > maxBuffered {
		target = maxBuffered
	}
	if target > cap(c.buf) {
		grown := make([]byte, len(c.buf), target)
		copy(grown, c.buf)
		c.buf = grown
	}
	if cap(c.buf) > c.peakCap {
		c.peakCap = cap(c.buf)
	}
	chunk := cap(c.buf) - len(c.buf)
	n, err := c.r.Read(c.buf[len(c.buf) : len(c.buf)+chunk])
	c.buf = c.buf[:len(c.buf)+n]
	if err != nil && n > 0 {
		// 数据与错误同时到达：先记下错误，让调用方消化本次数据。
		c.pendingErr = err
		return nil
	}
	return err
}

// dropHead 从缓冲头部移除 n 个字节并左移剩余数据。
func (c *FramedConn) dropHead(n int) {
	if n <= 0 {
		return
	}
	c.discardBytes += uint64(n)
	remaining := copy(c.buf, c.buf[n:])
	c.buf = c.buf[:remaining]
}

// ReadFrame 返回下一帧通过完整性校验的数据，坏帧永远不会出现在这里。
//
// 恢复策略不依赖（可能已损坏的）长度字段：枚举缓冲内所有 magic 候选，
// 对每个候选尝试按其声明长度做 CRC 校验。第一个通过校验的候选即为
// 下一帧，候选之前的字节全部作为坏帧数据丢弃；没有候选能通过时，补
// 数据继续。这样即使坏帧载荷或长度字段中出现伪 magic，也不会吞掉
// 后续真实好帧——只要好帧完整到达就一定能被识别并交付。
func (c *FramedConn) ReadFrame() (Frame, error) {
	return c.readFrameBounded(true)
}

// readFrameBounded 是 ReadFrame 的实现；checkCRC=false 仅用于基准
// 测试隔离 CRC 开销，生产路径始终为 true。
func (c *FramedConn) readFrameBounded(checkCRC bool) (Frame, error) {
	for {
		off := 0
		needRefill := false
		for {
			idx := indexMagic(c.buf[off:])
			if idx < 0 {
				break
			}
			off += idx
			if f, ok, complete := c.tryFrameAtBounded(off, checkCRC); ok {
				// 确认好帧前，其之前每个无效 magic 候选对应一个坏帧。
				c.badFrames += uint64(countMagic(c.buf[:off]))
				if off > 0 {
					c.resyncs++
				}
				c.dropHead(off + HeaderSize + len(f.Payload))
				c.goodFrames++
				return f, nil
			} else if !complete {
				// 该候选的帧尚未到齐：它以及之后的候选都无法判定，
				// 先补数据再重试，避免提前丢弃可能有效的候选。
				needRefill = true
				break
			}
			off += 2 // 候选无效，尝试下一个 magic
		}
		if needRefill {
			if err := c.refillOrEOF(); err != nil {
				return Frame{}, err
			}
			continue
		}

		// 没有任何可用候选。保留最后一个 magic 字节（可能是截断 magic），
		// 丢弃其余噪声后补数据。
		discardUntil := len(c.buf)
		if keep := trailingMagicPrefix(c.buf); keep > 0 {
			discardUntil = len(c.buf) - keep
		}
		if discardUntil > 0 {
			c.badFrames += uint64(countMagic(c.buf[:discardUntil]))
			c.resyncs++
			c.dropHead(discardUntil)
		}
		if err := c.refillOrEOF(); err != nil {
			return Frame{}, err
		}
	}
}

// refillOrEOF 补一段数据；流结束时按是否存在残留字节返回
// ErrUnexpectedEOF 或干净的 EOF。
func (c *FramedConn) refillOrEOF() error {
	err := c.fill()
	if err == nil {
		return nil
	}
	if err == io.EOF && c.hasPartialFrame() {
		return io.ErrUnexpectedEOF
	}
	return err
}

// tryFrameAtBounded 校验 buf[off] 处的候选帧。
// complete=false 表示数据不足，需补数据后重试，调用方不得丢弃该候选。
func (c *FramedConn) tryFrameAtBounded(off int, checkCRC bool) (f Frame, ok, complete bool) {
	if len(c.buf)-off < HeaderSize {
		return Frame{}, false, false
	}
	length := binary.BigEndian.Uint32(c.buf[off+2:])
	seq := binary.BigEndian.Uint32(c.buf[off+6:])
	if length > MaxPayloadSize {
		return Frame{}, false, true
	}
	frameLen := HeaderSize + int(length)
	if len(c.buf)-off < frameLen {
		return Frame{}, false, false
	}
	wantCRC := binary.BigEndian.Uint32(c.buf[off+10:])
	if checkCRC {
		gotCRC := payloadCRC(length, seq, c.buf[off+HeaderSize:off+frameLen])
		if gotCRC != wantCRC {
			return Frame{}, false, true
		}
	}
	payload := make([]byte, length)
	copy(payload, c.buf[off+HeaderSize:off+frameLen])
	return Frame{Seq: seq, Payload: payload}, true, true
}

// hasPartialFrame 判断缓冲尾部是否存在截断的帧/magic，EOF 时应报
// ErrUnexpectedEOF 而非干净的 EOF。
func (c *FramedConn) hasPartialFrame() bool {
	return len(c.buf) > 0
}

// trailingMagicPrefix 返回 buf 末尾与 magic 前缀匹配的字节数（0 或 1；
// 完整两字节 magic 会被枚举逻辑处理，不会留到这里）。
func trailingMagicPrefix(buf []byte) int {
	if len(buf) > 0 && buf[len(buf)-1] == 0xA5 {
		return 1
	}
	return 0
}

// indexMagic 返回 magic（0xA55A）在 buf 中的字节下标，未找到返回 -1。
func indexMagic(buf []byte) int {
	const hi, lo = 0xA5, 0x5A
	for i := 0; i+1 < len(buf); i++ {
		if buf[i] == hi && buf[i+1] == lo {
			return i
		}
	}
	return -1
}

// countMagic 统计 buf 中 magic（0xA55A）出现次数，用于坏帧候选计数。
func countMagic(buf []byte) int {
	const hi, lo = 0xA5, 0x5A
	n := 0
	for i := 0; i+1 < len(buf); i++ {
		if buf[i] == hi && buf[i+1] == lo {
			n++
		}
	}
	return n
}
