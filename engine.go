package rangeconverge

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type manifestFile struct {
	Version     int         `json:"version"`
	NextTableID uint64      `json:"next_table_id"`
	NextSeq     uint64      `json:"next_seq"`
	Tables      []TableInfo `json:"tables"`
}

type Engine struct {
	dir          string
	lockFile     *os.File
	commitMu     sync.Mutex
	scanGate     sync.RWMutex
	scanWG       sync.WaitGroup
	closed       atomic.Bool
	boundaries   *BoundarySet
	boundaryLog  *BoundaryLog
	mem          *MemTable
	wal          *os.File
	layerMu      sync.RWMutex
	tables       []*Table
	nextTableID  uint64
	nextSeq      uint64
	manifestPath string
}

const (
	autoFlushMemEntries = 100_000
	putBatchEntries     = 10_000
)

func Open(dir string) (*Engine, error) {
	absolute, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(absolute, 0o755); err != nil {
		return nil, err
	}
	lockFile, err := os.OpenFile(filepath.Join(absolute, "engine.lock"), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(lockFile.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = lockFile.Close()
		return nil, fmt.Errorf("open engine: %w", err)
	}
	engine := &Engine{
		dir:          absolute,
		lockFile:     lockFile,
		boundaries:   NewBoundarySet(),
		mem:          NewMemTable(),
		manifestPath: filepath.Join(absolute, "manifest.json"),
	}

	boundaryLog, restoredBoundaries, err := OpenBoundaryLog(filepath.Join(absolute, "boundaries.jsonl"))
	if err != nil {
		_ = lockFile.Close()
		return nil, err
	}
	engine.boundaryLog = boundaryLog
	var maxBoundarySeq uint64
	for _, boundary := range restoredBoundaries {
		engine.boundaries.Restore(boundary)
		if boundary.Seq > maxBoundarySeq {
			maxBoundarySeq = boundary.Seq
		}
	}

	walPath := filepath.Join(absolute, "wal.log")
	maxWALSeq, err := replayWAL(walPath, func(entry Entry) { engine.mem.Put(entry) })
	if err != nil {
		_ = boundaryLog.Close()
		_ = lockFile.Close()
		return nil, err
	}
	wal, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		_ = boundaryLog.Close()
		_ = lockFile.Close()
		return nil, err
	}
	engine.wal = wal

	manifest, manifestErr := readManifest(engine.manifestPath)
	var infos []TableInfo
	if manifestErr == nil {
		engine.nextTableID = manifest.NextTableID
		engine.nextSeq = manifest.NextSeq
		infos = manifest.Tables
	} else if !os.IsNotExist(manifestErr) {
		_ = wal.Close()
		_ = boundaryLog.Close()
		_ = lockFile.Close()
		return nil, manifestErr
	} else {
		infos, err = listTableFiles(absolute)
		if err != nil {
			_ = wal.Close()
			_ = boundaryLog.Close()
			_ = lockFile.Close()
			return nil, err
		}
	}
	for _, info := range infos {
		table, err := OpenTable(info)
		if err != nil {
			for _, opened := range engine.tables {
				_ = opened.Close()
			}
			_ = wal.Close()
			_ = boundaryLog.Close()
			_ = lockFile.Close()
			return nil, err
		}
		engine.tables = append(engine.tables, table)
		if table.ID() > engine.nextTableID {
			engine.nextTableID = table.ID()
		}
	}
	if maxWALSeq+1 > engine.nextSeq {
		engine.nextSeq = maxWALSeq + 1
	}
	if maxBoundarySeq+1 > engine.nextSeq {
		engine.nextSeq = maxBoundarySeq + 1
	}
	engine.reconcileOrphanTables(infos)
	return engine, nil
}

func readManifest(path string) (manifestFile, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return manifestFile{}, err
	}
	var manifest manifestFile
	if err := json.Unmarshal(data, &manifest); err != nil {
		return manifestFile{}, err
	}
	if manifest.Version == 0 {
		manifest.Version = 1
	}
	return manifest, nil
}

func listTableFiles(dir string) ([]TableInfo, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var infos []TableInfo
	for _, entry := range entries {
		name := entry.Name()
		if len(name) < len("table-00000000000000000000.sst") ||
			name[:6] != "table-" || name[len(name)-4:] != ".sst" {
			continue
		}
		idText := name[6 : len(name)-4]
		id, err := strconv.ParseUint(idText, 10, 64)
		if err != nil {
			continue
		}
		info := TableInfo{ID: id, Path: filepath.Join(dir, name)}
		if stat, err := entry.Info(); err == nil {
			info.Records = 0
			_ = stat.Size()
		}
		infos = append(infos, info)
	}
	sort.Slice(infos, func(i, j int) bool { return infos[i].ID < infos[j].ID })
	return infos, nil
}

func (engine *Engine) reconcileOrphanTables(referenced []TableInfo) {
	known := make(map[string]bool, len(referenced))
	for _, info := range referenced {
		known[info.Path] = true
	}
	entries, err := os.ReadDir(engine.dir)
	if err != nil {
		return
	}
	for _, entry := range entries {
		name := entry.Name()
		path := filepath.Join(engine.dir, name)
		if (len(name) > 7 && name[:7] == ".table-" && filepath.Ext(name) == ".tmp") ||
			(len(name) > 6 && name[:6] == "table-" &&
				filepath.Ext(name) == ".sst" && !known[path]) {
			_ = os.Remove(path)
		}
	}
}

func (engine *Engine) persistManifest() error {
	engine.layerMu.RLock()
	infos := make([]TableInfo, 0, len(engine.tables))
	for _, table := range engine.tables {
		infos = append(infos, table.Info())
	}
	engine.layerMu.RUnlock()
	manifest := manifestFile{
		Version:     1,
		NextTableID: engine.nextTableID,
		NextSeq:     engine.nextSeq,
		Tables:      infos,
	}
	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return err
	}
	tmpPath := engine.manifestPath + ".tmp"
	if err := os.WriteFile(tmpPath, data, 0o644); err != nil {
		return err
	}
	file, err := os.OpenFile(tmpPath, os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, engine.manifestPath); err != nil {
		return err
	}
	return syncDirectory(engine.dir)
}

func (engine *Engine) beginScan() error {
	engine.scanGate.RLock()
	defer engine.scanGate.RUnlock()
	if engine.closed.Load() {
		return ErrClosed
	}
	engine.scanWG.Add(1)
	return nil
}

func (engine *Engine) endScan() { engine.scanWG.Done() }

func (engine *Engine) PutMany(puts []Put) error {
	if engine.closed.Load() {
		return ErrClosed
	}
	engine.commitMu.Lock()
	defer engine.commitMu.Unlock()
	if engine.closed.Load() {
		return ErrClosed
	}
	if len(puts) == 0 {
		return nil
	}
	for start := 0; start < len(puts); start += putBatchEntries {
		end := start + putBatchEntries
		if end > len(puts) {
			end = len(puts)
		}
		entries := make([]Entry, 0, end-start)
		for _, put := range puts[start:end] {
			entry := Entry{
				Key:   cloneBytes(put.Key),
				Value: cloneBytes(put.Value),
				Seq:   engine.nextSeq,
			}
			engine.nextSeq++
			entries = append(entries, entry)
			engine.mem.Put(entry)
		}
		if engine.wal != nil {
			if err := writeWALBatch(engine.wal, entries); err != nil {
				return err
			}
		}
		if engine.mem.Len() >= autoFlushMemEntries {
			if err := engine.flushMemLocked(); err != nil {
				return err
			}
		}
	}
	return nil
}

func (engine *Engine) Put(key, value []byte) error {
	return engine.PutMany([]Put{{Key: key, Value: value}})
}

func (engine *Engine) Delete(key []byte) error {
	if engine.closed.Load() {
		return ErrClosed
	}
	engine.commitMu.Lock()
	defer engine.commitMu.Unlock()
	if engine.closed.Load() {
		return ErrClosed
	}
	seq := engine.nextSeq
	engine.nextSeq++
	entry := Entry{Key: cloneBytes(key), Seq: seq, Deleted: true}
	engine.mem.Put(entry)
	if engine.wal != nil {
		if err := writeWALBatch(engine.wal, []Entry{entry}); err != nil {
			return err
		}
	}
	return nil
}

func (engine *Engine) DeleteRange(start, end []byte) (Boundary, error) {
	if compareBytes(start, end) > 0 {
		return Boundary{}, fmt.Errorf("range start is after end")
	}
	if engine.closed.Load() {
		return Boundary{}, ErrClosed
	}
	engine.commitMu.Lock()
	defer engine.commitMu.Unlock()
	if engine.closed.Load() {
		return Boundary{}, ErrClosed
	}
	seq := engine.nextSeq
	engine.nextSeq++
	boundary := engine.boundaries.Add(start, end, seq, time.Now())
	if engine.boundaryLog != nil {
		if err := engine.boundaryLog.Append(boundary); err != nil {
			return Boundary{}, err
		}
	}
	return boundary, nil
}

func (engine *Engine) BoundaryCount() int { return engine.boundaries.Len() }

func (engine *Engine) TableCount() int {
	engine.layerMu.RLock()
	defer engine.layerMu.RUnlock()
	return len(engine.tables)
}

func (engine *Engine) Close() error {
	if engine == nil || !engine.closed.CompareAndSwap(false, true) {
		return nil
	}
	engine.scanGate.Lock()
	engine.scanGate.Unlock()
	engine.scanWG.Wait()
	engine.commitMu.Lock()
	defer engine.commitMu.Unlock()

	var closeErr error
	if engine.mem.Len() > 0 {
		if err := engine.flushMemLocked(); err != nil {
			closeErr = err
		}
	}
	if engine.wal != nil {
		if err := engine.wal.Close(); err != nil && closeErr == nil {
			closeErr = err
		}
	}
	if engine.boundaryLog != nil {
		if err := engine.boundaryLog.Close(); err != nil && closeErr == nil {
			closeErr = err
		}
	}
	engine.layerMu.Lock()
	for _, table := range engine.tables {
		if err := table.Close(); err != nil && closeErr == nil {
			closeErr = err
		}
	}
	engine.layerMu.Unlock()
	if engine.lockFile != nil {
		_ = syscall.Flock(int(engine.lockFile.Fd()), syscall.LOCK_UN)
		if err := engine.lockFile.Close(); err != nil && closeErr == nil {
			closeErr = err
		}
	}
	return closeErr
}
