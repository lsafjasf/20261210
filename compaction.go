package rangeconverge

import "time"

func (engine *Engine) flushMemLocked() error {
	if engine.mem.Len() == 0 {
		return nil
	}
	entries := engine.mem.SortedEntries()
	tableID := engine.nextTableID + 1
	table, err := WriteTableFile(engine.dir, tableID, entries)
	if err != nil {
		return err
	}
	engine.nextTableID = tableID
	engine.mem.Reset()
	engine.layerMu.Lock()
	engine.tables = append(engine.tables, table)
	engine.layerMu.Unlock()
	if err := engine.persistManifest(); err != nil {
		return err
	}
	if engine.wal != nil {
		if err := engine.wal.Truncate(0); err != nil {
			return err
		}
		if _, err := engine.wal.Seek(0, 0); err != nil {
			return err
		}
		if err := engine.wal.Sync(); err != nil {
			return err
		}
	}
	return nil
}

// Compact flushes the active memtable and converges every SST layer into one
// sorted table. Boundary filtering and duplicate/version collapse happen in the
// same merge used by scans, so compaction cannot expose a different boundary.
func (engine *Engine) Compact() (CompactionReport, error) {
	if engine.closed.Load() {
		return CompactionReport{}, ErrClosed
	}
	started := time.Now()
	engine.commitMu.Lock()
	defer engine.commitMu.Unlock()
	if engine.closed.Load() {
		return CompactionReport{}, ErrClosed
	}

	if err := engine.flushMemLocked(); err != nil {
		return CompactionReport{}, err
	}
	engine.layerMu.RLock()
	oldTables := append([]*Table(nil), engine.tables...)
	engine.layerMu.RUnlock()

	report := CompactionReport{TablesBefore: len(oldTables)}
	for _, table := range oldTables {
		report.InputRecords += table.Info().Records
	}
	if len(oldTables) == 0 {
		report.TablesAfter = 0
		report.DurationMS = float64(time.Since(started).Microseconds()) / 1000
		return report, nil
	}

	view := engine.boundaries.View()
	merged := make([]Entry, 0, report.InputRecords)
	err := engine.scanMerged(nil, oldTables, ScanOptions{}, view, func(row ScanRow) error {
		merged = append(merged, Entry{
			Key:   row.Key,
			Value: row.Value,
			Seq:   row.Seq,
		})
		return nil
	})
	if err != nil {
		return CompactionReport{}, err
	}
	report.OutputRecords = len(merged)

	var compacted *Table
	if len(merged) > 0 {
		tableID := engine.nextTableID + 1
		compacted, err = WriteTableFile(engine.dir, tableID, merged)
		if err != nil {
			return CompactionReport{}, err
		}
		engine.nextTableID = tableID
	}

	engine.layerMu.Lock()
	if compacted != nil {
		engine.tables = []*Table{compacted}
		report.TablesAfter = 1
	} else {
		engine.tables = nil
		report.TablesAfter = 0
	}
	engine.layerMu.Unlock()
	if err := engine.persistManifest(); err != nil {
		return CompactionReport{}, err
	}

	for _, oldTable := range oldTables {
		if oldTable != compacted {
			_ = oldTable.Destroy()
		}
	}
	report.DurationMS = float64(time.Since(started).Microseconds()) / 1000
	return report, nil
}
