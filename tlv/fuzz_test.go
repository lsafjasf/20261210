package tlv

import "testing"

func FuzzParseNoPanic(f *testing.F) {
	seeds := [][]byte{
		{},
		{0x00},
		{0x80, 0x01, 0x00, 0x00},
		{0x00, 0x01, 0x00, 0x02, 0xAA, 0xBB},
		{0x80, 0x01, 0xFF, 0xFF},
		{0x80, 0x01, 0x00, 0x04, 0x00, 0x02, 0x00, 0x00},
	}
	for _, s := range seeds {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		b := NewBudget(Limits{
			MaxDepth:        8,
			MaxMessageBytes: 4096,
			MaxNodes:        256,
		}, 0, 0)
		nodes, err := Parse(data, b)
		if err == nil {
			// A successful parse must be self-consistent.
			for _, n := range nodes {
				if n.ValueLo < 0 || n.ValueHi > len(data) || n.ValueLo > n.ValueHi {
					t.Fatalf("node value range out of bounds: %+v", n)
				}
				if n.Depth < 1 || n.Depth > 8 {
					t.Fatalf("node depth out of range: %+v", n)
				}
			}
		} else if ClassOf(err) == ClassOK {
			t.Fatal("non-nil error classified as OK")
		}
	})
}

func TestBoundaryClassificationConsistency(t *testing.T) {
	// A message sitting exactly on several boundaries.
	leaf := encodeTag(5, []byte{1, 2, 3}, false)
	nested := encodeTag(4, nil, true, leaf)
	msg := append(encodeTag(3, nil, true, nested),
		encodeTag(6, []byte("z"), false)...)

	limits := Limits{MaxDepth: 4, MaxMessageBytes: 64, MaxNodes: 16}

	reference, refErr := Parse(msg, NewBudget(limits, 0, 0))
	refClass := ClassOf(refErr)

	// Re-run the exact same bytes under many fresh budgets; classification
	// and node structure must be identical every time.
	for iter := 0; iter < 50; iter++ {
		got, err := Parse(msg, NewBudget(limits, 0, 0))
		if ClassOf(err) != refClass {
			t.Fatalf("iter %d class drift: %v vs %v", iter, err, refErr)
		}
		if refClass == ClassOK && len(got) != len(reference) {
			t.Fatalf("iter %d node count drift", iter)
		}
	}

	// One byte over the message-size limit must flip deterministically.
	oversized := make([]byte, limits.MaxMessageBytes+1)
	for iter := 0; iter < 50; iter++ {
		_, err := Parse(oversized, NewBudget(limits, 0, 0))
		if ClassOf(err) != ClassMessageSize {
			t.Fatalf("iter %d oversized class drift: %v", iter, err)
		}
	}
}

func TestDepthBoundaryExact(t *testing.T) {
	// Build a chain whose deepest node sits at exactly MaxDepth.
	var msg []byte
	leaf := encodeTag(100, []byte("d"), false)
	msg = leaf
	for d := 0; d < 4; d++ { // wrap 4 times -> deepest leaf at depth 5
		msg = encodeTag(uint16(90-d), nil, true, msg)
	}

	if _, err := Parse(msg, NewBudget(Limits{MaxDepth: 5}, 0, 0)); err != nil {
		t.Fatalf("depth exactly at limit must pass: %v", err)
	}
	if _, err := Parse(msg, NewBudget(Limits{MaxDepth: 4}, 0, 0)); ClassOf(err) != ClassDepth {
		t.Fatalf("depth one over limit must be ClassDepth")
	}
}
