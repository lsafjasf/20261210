package tlv

// HeaderLen is the fixed TLV header size: 2-byte tag + 2-byte big-endian
// length. The high bit of the tag (ConstructedBit) marks a nested value.
const (
	HeaderLen      = 4
	ConstructedBit = 0x8000
)

// Node is one parsed TLV element. Leaf values are referenced into the
// original input slice (no copy); callers must not retain Node slices past
// the input's lifetime without copying themselves.
type Node struct {
	Tag     uint16 // tag with the constructed bit stripped
	Depth   int    // 1 = top-level node
	Start   int    // absolute offset of the node header in the input
	ValueLo int    // absolute offset of the first value byte
	ValueHi int    // absolute offset one past the last value byte
	ChildLo int    // index into the node slice, -1 for leaves
	ChildHi int
}

// IsConstructed reports whether the raw tag carried the nested bit.
func (n Node) IsConstructed() bool { return n.ChildLo >= 0 }

// Value returns the node's raw value as a sub-slice of the input.
func (n Node) Value(input []byte) []byte {
	return input[n.ValueLo:n.ValueHi]
}

type frame struct {
	nodeIdx int // index of the owning node in out
	end     int // absolute offset where this frame must end
	pos     int // current scan offset inside the frame
}

// Parse validates and parses one complete TLV message under the batch
// budget. It never panics on malformed input: every failure is returned as
// a *ParseError with a stable ErrorClass.
func Parse(input []byte, b *Budget) ([]Node, error) {
	if len(input) == 0 {
		return nil, newError(ClassEmpty, "zero-length message")
	}
	if b == nil {
		b = NewBudget(Limits{}, 0, 0)
	}
	if len(input) > b.maxMessageBytesV() {
		return nil, newError(ClassMessageSize,
			"message exceeds per-message byte limit")
	}
	if !b.reserveBytes(len(input)) {
		return nil, newError(ClassBudget, "batch byte budget exhausted")
	}

	out := make([]Node, 0, 16)
	stack := make([]frame, 0, b.maxDepthV()+1)

	// Root frame spans the whole message.
	root := Node{Tag: 0, Depth: 0, Start: 0, ValueLo: 0, ValueHi: len(input),
		ChildLo: 0, ChildHi: 0}
	out = append(out, root)
	stack = append(stack, frame{nodeIdx: 0, end: len(input), pos: 0})

	for len(stack) > 0 {
		topIdx := len(stack) - 1
		top := stack[topIdx]
		pos := top.pos

		if pos == top.end {
			// Frame fully consumed: close it and continue at the parent.
			// ChildHi is the internal index one past the last child.
			out[top.nodeIdx].ChildHi = len(out)
			stack = stack[:len(stack)-1]
			continue
		}
		if pos > top.end || pos+HeaderLen > top.end {
			return nil, newError(ClassTruncated,
				"header does not fit inside enclosing frame")
		}

		rawTag := uint16(input[pos])<<8 | uint16(input[pos+1])
		vlen := int(uint16(input[pos+2])<<8 | uint16(input[pos+3]))
		vlo := pos + HeaderLen
		vhi := vlo + vlen
		if vhi > top.end {
			return nil, newError(ClassTruncated,
				"declared value runs past enclosing frame")
		}

		// The synthetic root frame occupies depth 0; each open
		// constructed ancestor adds one frame, so the frame count equals
		// the new node's 1-based depth.
		depth := len(stack)
		constructed := rawTag&ConstructedBit != 0
		node := Node{
			Tag:     rawTag &^ ConstructedBit,
			Depth:   depth,
			Start:   pos,
			ValueLo: vlo,
			ValueHi: vhi,
			ChildLo: -1,
			ChildHi: -1,
		}
		// Every node, leaf or constructed, is checked against the
		// business-selected nesting depth before it is recorded.
		if depth > b.maxDepthV() {
			return nil, newError(ClassDepth,
				"node would exceed MaxDepth")
		}

		if constructed {
			// First child will be the next node appended.
			node.ChildLo = len(out) + 1
		}

		if len(out) >= b.maxNodesV() {
			return nil, newError(ClassNodeCount,
				"message would exceed MaxNodes")
		}
		if !b.reserveNode() {
			return nil, newError(ClassBudget, "batch node budget exhausted")
		}

		out = append(out, node)
		idx := len(out) - 1

		if constructed {
			stack[topIdx].pos = vhi // parent resumes after this child
			stack = append(stack, frame{nodeIdx: idx, end: vhi, pos: vlo})
		} else {
			stack[topIdx].pos = vhi
		}
	}

	root = out[0]
	if root.ChildHi != len(out) {
		return nil, newError(ClassInvalidContainer,
			"top-level TLVs do not cover the message")
	}
	result := out[1:] // drop the synthetic root
	// Re-base child indices onto the returned slice: internal indices
	// include the synthetic root at position 0.
	for i := range result {
		if result[i].ChildLo >= 0 {
			result[i].ChildLo -= 1
			result[i].ChildHi -= 1
		}
	}
	return result, nil
}
