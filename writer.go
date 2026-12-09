package framedconn

import "io"

// FrameWriter 把带完整性校验的帧写入底层字节流。
type FrameWriter struct {
	w io.Writer
}

// NewFrameWriter 包装一个字节流写入器。
func NewFrameWriter(w io.Writer) *FrameWriter {
	return &FrameWriter{w: w}
}

// WriteFrame 编码并完整写出一帧；返回的 n 为写入的线路字节数。
func (f *FrameWriter) WriteFrame(seq uint32, payload []byte) (int, error) {
	raw, err := EncodeFrame(seq, payload)
	if err != nil {
		return 0, err
	}
	n, err := f.w.Write(raw)
	if err != nil {
		return n, err
	}
	if n != len(raw) {
		return n, io.ErrShortWrite
	}
	return n, nil
}
