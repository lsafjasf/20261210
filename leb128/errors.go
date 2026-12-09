package leb128

import "errors"

// Sentinel errors give callers a stable, exhaustive classification for every
// rejected input. Every decode failure wraps exactly one of these values, so
// rejection rate and error-category accounting are both unambiguous.
var (
	// ErrEmpty is returned when zero bytes are available for a value.
	ErrEmpty = errors.New("leb128: empty input")

	// ErrTruncated is returned when the last byte still requests a
	// continuation byte that the input does not contain.
	ErrTruncated = errors.New("leb128: truncated varint")

	// ErrOverflow is returned when the encoded magnitude does not fit in the
	// target width, or when the encoding runs past the maximum legal length.
	ErrOverflow = errors.New("leb128: value overflows target width")

	// ErrNonCanonical is returned for an overlong encoding: the same value
	// could have been represented in fewer bytes.
	ErrNonCanonical = errors.New("leb128: non-canonical (overlong) encoding")

	// ErrTooManyValues is returned by Batch when the value cap is exceeded.
	ErrTooManyValues = errors.New("leb128: batch value cap exceeded")
)

// DecodeError pairs a classification sentinel with the byte offset at which
// the offending value begins. It supports errors.Is without string matching.
type DecodeError struct {
	Offset int
	Err    error
}

func (e *DecodeError) Error() string {
	return "leb128: at offset " + itoa(e.Offset) + ": " + e.Err.Error()
}

func (e *DecodeError) Unwrap() error { return e.Err }

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [24]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}
