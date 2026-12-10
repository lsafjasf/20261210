package store

import "context"

func (db *DB) Compact(ctx context.Context) (int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if db.closed.Load() {
		return 0, ErrClosed
	}

	db.compactMu.Lock()
	defer db.compactMu.Unlock()

	if err := ctx.Err(); err != nil {
		return 0, err
	}

	minimum := db.minSnapshotSequence()
	candidates := db.snapshotEntries()
	removedTotal := 0
	for _, candidate := range candidates {
		if err := ctx.Err(); err != nil {
			return removedTotal, err
		}

		candidate.entry.mu.Lock()
		removed, freed := compactEntry(candidate.entry, minimum)
		candidate.entry.mu.Unlock()

		if removed == 0 {
			continue
		}
		removedTotal += removed
		db.versions.Add(-int64(removed))
		db.memBytes.Add(^uint64(freed - 1))
		db.compactedVersions.Add(uint64(removed))
		db.freedBytes.Add(freed)
	}

	db.compactions.Add(1)
	return removedTotal, nil
}

// compactEntry truncates the oldest unreachable tail of one key chain. The
// retained anchor is the first version at or below the oldest active snapshot
// sequence. Snapshot traversal stops at that anchor before reading its next
// link, so truncating the link is safe while readers use fixed sequences.
func compactEntry(target *entry, minimum uint64) (int, uint64) {
	head := target.head.Load()
	if head == nil || head.next == nil {
		return 0, 0
	}

	var anchor *version
	current := head
	if minimum == ^uint64(0) {
		anchor = head
	} else {
		for current != nil {
			if current.sequence <= minimum {
				anchor = current
				break
			}
			current = current.next
		}
		if anchor == nil {
			return 0, 0
		}
	}

	var removed int
	var freed uint64
	for removedNode := anchor.next; removedNode != nil; removedNode = removedNode.next {
		removed++
		freed += removedNode.size
	}
	if removed == 0 {
		return 0, 0
	}
	anchor.next = nil
	return removed, freed
}
