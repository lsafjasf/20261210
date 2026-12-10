package rangeconverge

import (
	"bytes"
	"sync"
	"time"
)

// Boundary is one committed range-delete boundary. A record is hidden by a
// boundary only when its commit sequence is not newer than the boundary.
type Boundary struct {
	ID        uint64    `json:"id"`
	Seq       uint64    `json:"seq"`
	Start     []byte    `json:"start"`
	End       []byte    `json:"end"`
	CreatedAt time.Time `json:"created_at"`
}

// BoundaryView is an immutable scan-time view of all boundaries. Every layer
// consulted by one scan receives the same view.
type BoundaryView []Boundary

func (view BoundaryView) contains(key []byte, boundary Boundary) bool {
	return bytes.Compare(key, boundary.Start) >= 0 && bytes.Compare(key, boundary.End) < 0
}

// Hides returns the newest covering boundary whose commit is at least as new
// as recordSeq. Newer writes inside the deleted range remain visible.
func (view BoundaryView) Hides(key []byte, recordSeq uint64) (Boundary, bool) {
	var selected Boundary
	found := false
	for _, boundary := range view {
		if !view.contains(key, boundary) || boundary.Seq < recordSeq {
			continue
		}
		if !found || boundary.Seq > selected.Seq ||
			(boundary.Seq == selected.Seq && boundary.ID > selected.ID) {
			selected = boundary
			found = true
		}
	}
	return selected, found
}

func (view BoundaryView) Len() int { return len(view) }

// BoundarySet owns the append-only global boundary log used by every layer.
type BoundarySet struct {
	mu         sync.RWMutex
	nextID     uint64
	boundaries []Boundary
}

func NewBoundarySet() *BoundarySet {
	return &BoundarySet{}
}

func cloneBytes(input []byte) []byte {
	if input == nil {
		return nil
	}
	output := make([]byte, len(input))
	copy(output, input)
	return output
}

func (set *BoundarySet) Add(start, end []byte, seq uint64, createdAt time.Time) Boundary {
	set.mu.Lock()
	defer set.mu.Unlock()
	set.nextID++
	boundary := Boundary{
		ID:        set.nextID,
		Seq:       seq,
		Start:     cloneBytes(start),
		End:       cloneBytes(end),
		CreatedAt: createdAt.UTC(),
	}
	set.boundaries = append(set.boundaries, boundary)
	return boundary
}

func (set *BoundarySet) Restore(boundary Boundary) {
	set.mu.Lock()
	defer set.mu.Unlock()
	if boundary.ID > set.nextID {
		set.nextID = boundary.ID
	}
	boundary.Start = cloneBytes(boundary.Start)
	boundary.End = cloneBytes(boundary.End)
	set.boundaries = append(set.boundaries, boundary)
}

func (set *BoundarySet) View() BoundaryView {
	set.mu.RLock()
	defer set.mu.RUnlock()
	view := make(BoundaryView, len(set.boundaries))
	copy(view, set.boundaries)
	return view
}

func (set *BoundarySet) Len() int {
	set.mu.RLock()
	defer set.mu.RUnlock()
	return len(set.boundaries)
}
