package tlv

import "testing"

func TestBudgetByteQuotaExhausted(t *testing.T) {
	msg := encodeTag(1, []byte("abcdef"), false) // 10 bytes
	// Batch allows only one message worth minus one byte.
	b := NewBudget(Limits{}, int64(len(msg))-1, 0)

	if _, err := Parse(msg, b); ClassOf(err) != ClassBudget {
		t.Fatalf("first message should exhaust budget, got %v", err)
	}
	snap := b.snapshot()
	if snap.Denied == 0 {
		t.Fatal("expected a denied reservation")
	}
}

func TestBudgetNodeQuotaExhausted(t *testing.T) {
	msg := append(encodeTag(1, nil, false), encodeTag(2, nil, false)...)
	b := NewBudget(Limits{}, 0, 1) // only one node for the whole batch

	_, err := Parse(msg, b)
	if ClassOf(err) != ClassBudget {
		t.Fatalf("want budget class, got %v", err)
	}
}

func TestBudgetAllowsMultipleMessages(t *testing.T) {
	msg := encodeTag(1, []byte("v"), false) // 5 bytes
	b := NewBudget(Limits{}, int64(len(msg))*3, 0)
	for i := 0; i < 3; i++ {
		if _, err := Parse(msg, b); err != nil {
			t.Fatalf("message %d rejected: %v", i, err)
		}
	}
	if _, err := Parse(msg, b); ClassOf(err) != ClassBudget {
		t.Fatalf("fourth message must be budget-exhausted")
	}
}

func TestNormalizationCaps(t *testing.T) {
	b := NewBudget(Limits{
		MaxDepth:        HardMaxDepth * 2,
		MaxMessageBytes: HardMaxMessageBytes * 2,
		MaxNodes:        HardMaxNodes * 2,
	}, 0, 0)
	if b.maxDepthV() != HardMaxDepth ||
		b.maxMessageBytesV() != HardMaxMessageBytes ||
		b.maxNodesV() != HardMaxNodes {
		t.Fatal("limits must clamp to hard ceilings")
	}

	defaults := NewBudget(Limits{}, 0, 0)
	if defaults.maxDepthV() != HardMaxDepth {
		t.Fatal("zero limit should fall back to hard ceiling")
	}
}
