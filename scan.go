package rangeconverge

import "container/heap"

type heapItem struct {
	key    []byte
	source int
}

type ScanViewFunc func(ScanRow, BoundaryView) error

type keyHeap []*heapItem

func (items keyHeap) Len() int { return len(items) }
func (items keyHeap) Less(i, j int) bool {
	return compareBytes(items[i].key, items[j].key) < 0
}
func (items keyHeap) Swap(i, j int) { items[i], items[j] = items[j], items[i] }

func (items *keyHeap) Push(value any) {
	*items = append(*items, value.(*heapItem))
}

func (items *keyHeap) Pop() any {
	old := *items
	last := len(old) - 1
	item := old[last]
	old[last] = nil
	*items = old[:last]
	return item
}

type mergeSource struct {
	mem     []Entry
	memIdx  int
	cursor  *tableCursor
	current Entry
	has     bool
}

func newMemMergeSource(entries []Entry) *mergeSource {
	source := &mergeSource{mem: entries}
	_ = source.advance()
	return source
}

func newTableMergeSource(table *Table) *mergeSource {
	source := &mergeSource{cursor: newTableCursor(table)}
	_ = source.advance()
	return source
}

func (source *mergeSource) advance() error {
	if source.mem != nil {
		if source.memIdx < len(source.mem) {
			source.current = source.mem[source.memIdx]
			source.memIdx++
			source.has = true
		} else {
			source.has = false
		}
		return nil
	}
	entry, ok := source.cursor.Next()
	if ok {
		source.current = entry
		source.has = true
		return nil
	}
	source.has = false
	return source.cursor.Err()
}

func visibleRow(entry Entry, view BoundaryView) (ScanRow, bool) {
	if entry.Deleted {
		return ScanRow{}, false
	}
	if boundary, hidden := view.Hides(entry.Key, entry.Seq); hidden {
		return ScanRow{Key: entry.Key, Seq: entry.Seq, BoundaryID: boundary.ID}, false
	}
	return ScanRow{Key: entry.Key, Value: entry.Value, Seq: entry.Seq}, true
}

// ScanStream performs one coherent scan. The boundary view is pinned before any
// layer is read and is reused by memtable and every SST cursor.
func (engine *Engine) ScanStream(options ScanOptions, emit ScanFunc) error {
	_, err := engine.ScanStreamView(options, func(row ScanRow, _ BoundaryView) error {
		return emit(row)
	})
	return err
}

// ScanStreamView also returns the exact pinned boundary view used by the scan.
func (engine *Engine) ScanStreamView(options ScanOptions, emit ScanViewFunc) (BoundaryView, error) {
	if err := engine.beginScan(); err != nil {
		return nil, err
	}
	defer engine.endScan()

	view := engine.boundaries.View()
	engine.layerMu.RLock()
	tables := make([]*Table, len(engine.tables))
	copy(tables, engine.tables)
	for _, table := range tables {
		table.Acquire()
	}
	engine.layerMu.RUnlock()
	defer func() {
		for _, table := range tables {
			table.Release()
		}
	}()

	memEntries := engine.mem.SortedEntries()
	emitted := 0
	filtered := func(row ScanRow) error {
		if options.Limit > 0 && emitted >= options.Limit {
			return errScanLimit
		}
		emitted++
		return emit(row, view)
	}

	if len(tables) == 1 && len(memEntries) == 0 {
		err := engine.scanTableDirect(tables[0], options, view, filtered)
		return view, err
	}
	err := engine.scanMerged(memEntries, tables, options, view, filtered)
	return view, err
}

var errScanLimit = &Error{Message: "scan limit reached"}

func (engine *Engine) scanTableDirect(
	table *Table,
	options ScanOptions,
	view BoundaryView,
	emit ScanFunc,
) error {
	cursor := newTableCursor(table)
	for {
		entry, ok := cursor.Next()
		if !ok {
			return cursor.Err()
		}
		if options.End != nil && compareBytes(entry.Key, options.End) >= 0 {
			return nil
		}
		if !inScanRange(entry.Key, options) {
			continue
		}
		row, visible := visibleRow(entry, view)
		if !visible {
			continue
		}
		if err := emit(row); err != nil {
			if err == errScanLimit {
				return nil
			}
			return err
		}
	}
}

func (engine *Engine) scanMerged(
	memEntries []Entry,
	tables []*Table,
	options ScanOptions,
	view BoundaryView,
	emit ScanFunc,
) error {
	sources := make([]*mergeSource, 0, len(tables)+1)
	if len(memEntries) > 0 {
		sources = append(sources, newMemMergeSource(memEntries))
	}
	for _, table := range tables {
		sources = append(sources, newTableMergeSource(table))
	}
	heapItems := &keyHeap{}
	for index, source := range sources {
		if source.has {
			heap.Push(heapItems, &heapItem{key: source.current.Key, source: index})
		}
	}
	heap.Init(heapItems)

	for heapItems.Len() > 0 {
		first := heap.Pop(heapItems).(*heapItem)
		key := first.key
		group := []*heapItem{first}
		for heapItems.Len() > 0 {
			top := (*heapItems)[0]
			if compareBytes(top.key, key) != 0 {
				break
			}
			group = append(group, heap.Pop(heapItems).(*heapItem))
		}

		var latest Entry
		haveLatest := false
		for _, item := range group {
			entry := sources[item.source].current
			if !haveLatest || entry.Seq > latest.Seq {
				latest = entry
				haveLatest = true
			}
		}
		for _, item := range group {
			source := sources[item.source]
			if err := source.advance(); err != nil {
				return err
			}
			if source.has {
				heap.Push(heapItems, &heapItem{key: source.current.Key, source: item.source})
			}
		}

		if options.End != nil && compareBytes(key, options.End) >= 0 {
			return nil
		}
		if !inScanRange(key, options) || !haveLatest {
			continue
		}
		row, visible := visibleRow(latest, view)
		if !visible {
			continue
		}
		if err := emit(row); err != nil {
			if err == errScanLimit {
				return nil
			}
			return err
		}
	}
	return nil
}

func (engine *Engine) ScanAll(options ScanOptions) ([]ScanRow, error) {
	var rows []ScanRow
	err := engine.ScanStream(options, func(row ScanRow) error {
		rows = append(rows, ScanRow{
			Key:        cloneBytes(row.Key),
			Value:      cloneBytes(row.Value),
			Seq:        row.Seq,
			BoundaryID: row.BoundaryID,
		})
		return nil
	})
	if err != nil {
		return nil, err
	}
	return rows, nil
}

func CountScan(engine *Engine, options ScanOptions) (int, error) {
	count := 0
	err := engine.ScanStream(options, func(ScanRow) error {
		count++
		return nil
	})
	return count, err
}
