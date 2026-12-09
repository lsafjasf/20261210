package framedconn

import "errors"

var (
	// ErrPayloadTooLarge 表示帧声明的载荷超过 MaxPayloadSize，
	// 该帧被丢弃并触发边界重同步。
	ErrPayloadTooLarge = errors.New("framedconn: frame payload exceeds MaxPayloadSize")
)
