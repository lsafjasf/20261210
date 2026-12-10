package rangeconverge

var ErrClosed = &Error{Message: "rangeconverge engine is closed"}

type Error struct{ Message string }

func (e *Error) Error() string { return e.Message }

// Put is one caller write.
type Put struct {
	Key   []byte
	Value []byte
}

// Entry is the internal versioned record used by memtables, WAL and SSTs.
type Entry struct {
	Key     []byte
	Value   []byte
	Seq     uint64
	Deleted bool
}

// ScanRow is one visible logical key returned by a streaming scan.
type ScanRow struct {
	Key        []byte
	Value      []byte
	Seq        uint64
	BoundaryID uint64
}

type ScanOptions struct {
	Start []byte
	End   []byte
	Limit int
}

type ScanFunc func(ScanRow) error

type CompactionReport struct {
	TablesBefore  int     `json:"tables_before"`
	TablesAfter   int     `json:"tables_after"`
	InputRecords  int     `json:"input_records"`
	OutputRecords int     `json:"output_records"`
	DurationMS    float64 `json:"duration_ms"`
}

func inScanRange(key []byte, options ScanOptions) bool {
	if options.Start != nil && compareBytes(key, options.Start) < 0 {
		return false
	}
	if options.End != nil && compareBytes(key, options.End) >= 0 {
		return false
	}
	return true
}

func compareBytes(left, right []byte) int {
	for i := 0; i < len(left) && i < len(right); i++ {
		if left[i] != right[i] {
			return int(left[i]) - int(right[i])
		}
	}
	switch {
	case len(left) < len(right):
		return -1
	case len(left) > len(right):
		return 1
	default:
		return 0
	}
}
