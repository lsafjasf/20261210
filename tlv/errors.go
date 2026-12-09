package tlv

import "errors"

// ErrorClass is the stable classification of every parse failure.
// The set is fixed and ordered; callers may rely on the numeric values
// never changing, which is what makes boundary classification consistent
// across releases (same bytes, same limits -> same class).
type ErrorClass uint8

const (
	ClassOK ErrorClass = iota
	// ClassTruncated: a header or declared value runs past the enclosing
	// container end (or the input end for the root frame).
	ClassTruncated
	// ClassDepth: nesting the node would exceed MaxDepth.
	ClassDepth
	// ClassMessageSize: the raw input exceeds MaxMessageBytes.
	ClassMessageSize
	// ClassNodeCount: the frame/message would exceed MaxNodes.
	ClassNodeCount
	// ClassBudget: a batch-level resource budget (bytes or nodes) is spent.
	ClassBudget
	// ClassInvalidContainer: a constructed (nested) value's children do not
	// consume exactly the declared value length.
	ClassInvalidContainer
	// ClassEmpty: zero-length input.
	ClassEmpty
)

func (c ErrorClass) String() string {
	switch c {
	case ClassOK:
		return "ok"
	case ClassTruncated:
		return "truncated"
	case ClassDepth:
		return "depth_exceeded"
	case ClassMessageSize:
		return "message_size_exceeded"
	case ClassNodeCount:
		return "node_count_exceeded"
	case ClassBudget:
		return "budget_exhausted"
	case ClassInvalidContainer:
		return "invalid_container"
	case ClassEmpty:
		return "empty_input"
	default:
		return "unknown"
	}
}

// ParseError carries a stable class plus a human-readable detail.
type ParseError struct {
	Class ErrorClass
	Msg   string
}

func (e *ParseError) Error() string {
	return "tlv: " + e.Class.String() + ": " + e.Msg
}

func newError(c ErrorClass, msg string) *ParseError {
	return &ParseError{Class: c, Msg: msg}
}

// ClassOf returns the stable ErrorClass of any parser error. A nil error
// yields ClassOK; an error that is not a *ParseError yields ClassBudget,
// which only happens for unexpected internal conditions.
func ClassOf(err error) ErrorClass {
	if err == nil {
		return ClassOK
	}
	var pe *ParseError
	if errors.As(err, &pe) {
		return pe.Class
	}
	return ClassBudget
}

// Sentinel errors for callers that prefer errors.Is.
var (
	ErrTruncated        = errors.New("tlv: truncated frame")
	ErrDepthExceeded    = errors.New("tlv: depth limit exceeded")
	ErrMessageTooLarge  = errors.New("tlv: message too large")
	ErrNodeLimit        = errors.New("tlv: node limit exceeded")
	ErrBudgetExhausted  = errors.New("tlv: batch budget exhausted")
	ErrInvalidContainer = errors.New("tlv: constructed value not fully consumed")
	ErrEmptyInput       = errors.New("tlv: empty input")
)
