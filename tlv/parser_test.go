package tlv

import (
	"errors"
	"testing"
)

// encodeTag builds one TLV element. constructed marks the nested bit;
// children (when non-nil) are concatenated as the value and override val.
func encodeTag(tag uint16, val []byte, constructed bool, children ...[]byte) []byte {
	raw := tag
	if constructed {
		raw |= ConstructedBit
	}
	var value []byte
	if len(children) > 0 {
		for _, c := range children {
			value = append(value, c...)
		}
	} else {
		value = val
	}
	out := make([]byte, 0, HeaderLen+len(value))
	out = append(out, byte(raw>>8), byte(raw), byte(len(value)>>8), byte(len(value)))
	out = append(out, value...)
	return out
}

func TestParseFlatOK(t *testing.T) {
	msg := append(encodeTag(1, []byte("abc"), false),
		encodeTag(2, []byte("xy"), false)...)
	nodes, err := Parse(msg, NewBudget(Limits{}, 0, 0))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(nodes) != 2 {
		t.Fatalf("want 2 nodes, got %d", len(nodes))
	}
	if nodes[0].Tag != 1 || string(nodes[0].Value(msg)) != "abc" {
		t.Fatalf("node0 mismatch: %+v", nodes[0])
	}
	if nodes[0].Depth != 1 || nodes[1].Depth != 1 {
		t.Fatalf("depth should be 1, got %d/%d", nodes[0].Depth, nodes[1].Depth)
	}
}

func TestParseNestedOK(t *testing.T) {
	leaf := encodeTag(9, []byte("v"), false)
	mid := encodeTag(8, nil, true, leaf)
	top := encodeTag(7, nil, true, mid)

	nodes, err := Parse(top, NewBudget(Limits{MaxDepth: 4}, 0, 0))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// top, mid, leaf
	if len(nodes) != 3 {
		t.Fatalf("want 3 nodes, got %d", len(nodes))
	}
	if nodes[0].Tag != 7 || nodes[1].Tag != 8 || nodes[2].Tag != 9 {
		t.Fatalf("order/tags mismatch: %+v", nodes)
	}
	if nodes[0].Depth != 1 || nodes[1].Depth != 2 || nodes[2].Depth != 3 {
		t.Fatalf("depth chain wrong: %d %d %d",
			nodes[0].Depth, nodes[1].Depth, nodes[2].Depth)
	}
	if !nodes[0].IsConstructed() || nodes[2].IsConstructed() {
		t.Fatalf("constructed flags wrong")
	}
	if nodes[0].ChildLo != 1 || nodes[0].ChildHi != 3 {
		t.Fatalf("top child range wrong: %d..%d", nodes[0].ChildLo, nodes[0].ChildHi)
	}
}

func TestParseErrorsClassified(t *testing.T) {
	goodLeaf := encodeTag(1, []byte("a"), false)

	cases := []struct {
		name  string
		input []byte
		lim   Limits
		want  ErrorClass
	}{
		{"empty", nil, Limits{}, ClassEmpty},
		{"truncated header", []byte{0x00}, Limits{}, ClassTruncated},
		{
			"value past frame",
			append([]byte{0x00, 0x01, 0x00, 0x05}, 1, 2, 3),
			Limits{}, ClassTruncated,
		},
		{
			"message too large",
			make([]byte, 64),
			Limits{MaxMessageBytes: 32}, ClassMessageSize,
		},
		{
			"depth exceeded",
			encodeTag(1, nil, true,
				encodeTag(2, nil, true, goodLeaf)),
			Limits{MaxDepth: 1}, ClassDepth,
		},
		{
			"node limit",
			append(encodeTag(1, nil, false), encodeTag(2, nil, false)...),
			Limits{MaxNodes: 1}, ClassNodeCount,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse(tc.input, NewBudget(tc.lim, 0, 0))
			if got := ClassOf(err); got != tc.want {
				t.Fatalf("want class %s, got %s (err=%v)", tc.want, got, err)
			}
		})
	}
}

func TestInvalidContainerDetected(t *testing.T) {
	// Constructed TLV whose declared length exceeds its actual child
	// encoding: child leaf is 5 bytes, header claims 6.
	leaf := encodeTag(9, []byte("v"), false)
	bad := append([]byte{0x80, 0x01, 0x00, byte(len(leaf) + 1)}, leaf...)
	_, err := Parse(bad, NewBudget(Limits{}, 0, 0))
	if ClassOf(err) != ClassTruncated {
		t.Fatalf("want truncated, got %v", err)
	}

	// Constructed frame whose child does not fill it: leaf (5 bytes)
	// inside a 6-byte value leaves one byte, which cannot form a header.
	padded := append([]byte{0x80, 0x01, 0x00, 0x06}, leaf...)
	padded = append(padded, 0xAA)
	_, err = Parse(padded, NewBudget(Limits{}, 0, 0))
	if ClassOf(err) != ClassTruncated {
		t.Fatalf("want truncated for underfilled container, got %v", err)
	}
}

func TestSentinelErrors(t *testing.T) {
	if !errors.Is(ErrTruncated, ErrTruncated) {
		t.Fatal("sentinel identity broken")
	}
	if ClassOf(nil) != ClassOK {
		t.Fatal("nil error must classify as OK")
	}
	if ClassOf(errors.New("boom")) != ClassBudget {
		t.Fatal("unknown error must map to budget class defensively")
	}
}
