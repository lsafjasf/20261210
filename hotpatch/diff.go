package hotpatch

import (
	"fmt"
	"reflect"
	"time"
)

// MismatchKind classifies why a shadow result did not match the primary.
type MismatchKind uint8

const (
	// DiffValue: both succeeded but response bodies differ.
	DiffValue MismatchKind = iota
	// DiffError: success status or error class differs.
	DiffError
	// DiffTimeout: shadow exceeded its budget.
	DiffTimeout
)

func (k MismatchKind) String() string {
	switch k {
	case DiffError:
		return "error-mismatch"
	case DiffTimeout:
		return "shadow-timeout"
	default:
		return "value-mismatch"
	}
}

// Mismatch is a single observed divergence between primary and shadow.
type Mismatch struct {
	At         time.Time
	RequestID  string
	Primary    string
	Shadow     string
	Kind       MismatchKind
	PrimaryLat time.Duration
	ShadowLat  time.Duration
	Detail     string
}

// Differ decides whether two results are equivalent. A custom Differ can
// normalise volatile fields (timestamps, map ordering, generated IDs) before
// comparing, so semantic equality rather than byte equality drives the
// "结果串代为零" judgement.
type Differ interface {
	Compare(primary, shadow Result) (equal bool, detail string)
}

// Result is the normalised outcome of one invocation.
type Result struct {
	OK      bool
	Body    any
	Err     error
	Latency time.Duration
}

// DeepEqualDiff treats nil/non-nil error and reflect.DeepEqual on bodies as
// the equality contract.
type DeepEqualDiff struct{}

func (DeepEqualDiff) Compare(p, s Result) (bool, string) {
	if p.OK != s.OK || (p.Err == nil) != (s.Err == nil) {
		return false, fmt.Sprintf("status primary(ok=%v,err=%v) shadow(ok=%v,err=%v)",
			p.OK, errName(p.Err), s.OK, errName(s.Err))
	}
	if !reflect.DeepEqual(p.Body, s.Body) {
		return false, fmt.Sprintf("body primary=%#v shadow=%#v", p.Body, s.Body)
	}
	return true, ""
}

func errName(err error) string {
	if err == nil {
		return "<nil>"
	}
	return err.Error()
}
