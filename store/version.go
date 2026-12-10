package store

// version is an immutable node in a per-key newest-to-oldest chain.
type version struct {
	key      string
	value    []byte
	sequence uint64
	deleted  bool
	size     uint64
	next     *version
}

func newVersion(key string, value []byte, sequence uint64, deleted bool, next *version) *version {
	valueCopy := append([]byte(nil), value...)
	return &version{
		key:      key,
		value:    valueCopy,
		sequence: sequence,
		deleted:  deleted,
		size:     versionSize(key, valueCopy),
		next:     next,
	}
}

func versionSize(key string, value []byte) uint64 {
	return uint64(len(key)+len(value)) + 96
}

func versionAt(head *version, sequence uint64) *version {
	for current := head; current != nil; current = current.next {
		if current.sequence <= sequence {
			return current
		}
	}
	return nil
}

func chainLength(head *version) int {
	count := 0
	for current := head; current != nil; current = current.next {
		count++
	}
	return count
}
