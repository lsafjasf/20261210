package tlv

import "sync"

// Hard ceiling enforced even when a caller supplies no or an unbounded
// limit. 128 MiB is the product memory ceiling; the per-message cap stays
// comfortably below it so multiple in-flight messages cannot combine to
// breach the ceiling.
const (
	HardMaxMessageBytes = 32 << 20 // 32 MiB single message
	HardMaxDepth        = 128
	HardMaxNodes        = 1 << 20 // ~1M nodes per message
)

// Limits are the per-batch, business-selected resource caps. Zero values
// fall back to the hard ceilings; negative values explicitly mean
// "unlimited" for that dimension (the hard ceiling still applies to
// message size, since input bytes are always bounded).
type Limits struct {
	MaxDepth        int
	MaxMessageBytes int
	MaxNodes        int
}

// Budget is the batch-wide quota shared by every worker. All methods are
// safe for concurrent use. A Budget must be created with NewBudget.
type Budget struct {
	mu sync.Mutex

	maxDepth        int
	maxMessageBytes int
	maxNodes        int

	bytesRemaining int64
	nodesRemaining int64

	bytesUsed int64
	nodesUsed int64
	denied    int64
}

// NewBudget builds a batch budget. totalBytes/totalNodes <= 0 means
// unlimited at the batch level (per-message limits still apply).
func NewBudget(lim Limits, totalBytes, totalNodes int64) *Budget {
	b := &Budget{
		maxDepth:        normalize(lim.MaxDepth, HardMaxDepth),
		maxMessageBytes: normalize(lim.MaxMessageBytes, HardMaxMessageBytes),
		maxNodes:        normalize(lim.MaxNodes, HardMaxNodes),
	}
	if totalBytes > 0 {
		b.bytesRemaining = totalBytes
	} else {
		b.bytesRemaining = -1 // unlimited
	}
	if totalNodes > 0 {
		b.nodesRemaining = totalNodes
	} else {
		b.nodesRemaining = -1
	}
	return b
}

func normalize(v, hard int) int {
	switch {
	case v < 0:
		return hard
	case v == 0:
		return hard
	case v > hard:
		return hard
	default:
		return v
	}
}

func (b *Budget) maxDepthV() int        { return b.maxDepth }
func (b *Budget) maxMessageBytesV() int { return b.maxMessageBytes }
func (b *Budget) maxNodesV() int        { return b.maxNodes }

// reserveBytes atomically charges n input bytes against the batch quota.
// It returns false instead of blocking when the quota is spent, so a bad
// or oversized message can never exhaust process memory.
func (b *Budget) reserveBytes(n int) bool {
	if n <= 0 {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.bytesRemaining >= 0 && b.bytesRemaining < int64(n) {
		b.denied++
		return false
	}
	if b.bytesRemaining >= 0 {
		b.bytesRemaining -= int64(n)
	}
	b.bytesUsed += int64(n)
	return true
}

// reserveNode charges one parsed node against the batch node quota.
func (b *Budget) reserveNode() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.nodesRemaining == 0 {
		b.denied++
		return false
	}
	if b.nodesRemaining > 0 {
		b.nodesRemaining--
	}
	b.nodesUsed++
	return true
}

// Snapshot is a point-in-time view of batch consumption.
type Snapshot struct {
	BytesUsed int64
	NodesUsed int64
	Denied    int64
}

func (b *Budget) snapshot() Snapshot {
	b.mu.Lock()
	defer b.mu.Unlock()
	return Snapshot{BytesUsed: b.bytesUsed, NodesUsed: b.nodesUsed, Denied: b.denied}
}
