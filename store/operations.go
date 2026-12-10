package store

import (
	"sort"
	"strings"
)

const DefaultScanLimit = 10000

type Record struct {
	Key      string
	Value    []byte
	Sequence uint64
	Deleted  bool
}

type ScanOptions struct {
	Start  string
	End    string
	Prefix string
	Limit  int
}

type ScanResult struct {
	Records   []Record
	Start     string
	End       string
	Prefix    string
	Limit     int
	Truncated bool
}

func (db *DB) Put(key string, value []byte) (Record, error) {
	version, err := db.write(key, value, false)
	if err != nil {
		return Record{}, err
	}
	return recordFromVersion(version), nil
}

func (db *DB) Delete(key string) (Record, error) {
	version, err := db.write(key, nil, true)
	if err != nil {
		return Record{}, err
	}
	return recordFromVersion(version), nil
}

func (db *DB) Get(key string) (Record, error) {
	return db.GetAt(key, ^uint64(0))
}

func (db *DB) GetAt(key string, sequence uint64) (Record, error) {
	if db.closed.Load() {
		return Record{}, ErrClosed
	}
	if key == "" {
		return Record{}, ErrInvalidKey
	}

	target := db.lookup(key)
	if target == nil {
		return Record{}, ErrKeyNotFound
	}
	node := versionAt(target.head.Load(), sequence)
	if node == nil || node.deleted {
		return Record{}, ErrKeyNotFound
	}
	db.reads.Add(1)
	return recordFromVersion(node), nil
}

func (db *DB) ScanAt(sequence uint64, options ScanOptions) (ScanResult, error) {
	if db.closed.Load() {
		return ScanResult{}, ErrClosed
	}
	if options.Limit < 0 {
		return ScanResult{}, ErrScanLimit
	}
	if options.Limit == 0 {
		options.Limit = DefaultScanLimit
	}
	if options.Start != "" && options.End != "" && options.Start > options.End {
		return ScanResult{}, ErrInvalidRange
	}

	candidates := db.snapshotEntries()
	sort.Slice(candidates, func(left, right int) bool {
		return candidates[left].key < candidates[right].key
	})

	result := ScanResult{
		Start:  options.Start,
		End:    options.End,
		Prefix: options.Prefix,
		Limit:  options.Limit,
	}
	for _, candidate := range candidates {
		key := candidate.key
		if options.Start != "" && key < options.Start {
			continue
		}
		if options.End != "" && key >= options.End {
			continue
		}
		if options.Prefix != "" && !strings.HasPrefix(key, options.Prefix) {
			continue
		}

		node := versionAt(candidate.entry.head.Load(), sequence)
		if node == nil || node.deleted {
			continue
		}
		if len(result.Records) >= options.Limit {
			result.Truncated = true
			break
		}
		result.Records = append(result.Records, recordFromVersion(node))
	}
	db.scanRecords.Add(uint64(len(result.Records)))
	return result, nil
}

type scanCandidate struct {
	key   string
	entry *entry
}

func (db *DB) snapshotEntries() []scanCandidate {
	total := 0
	for _, shard := range db.shards {
		shard.mu.RLock()
		total += len(shard.items)
		shard.mu.RUnlock()
	}

	entries := make([]scanCandidate, 0, total)
	for _, shard := range db.shards {
		shard.mu.RLock()
		for key, item := range shard.items {
			entries = append(entries, scanCandidate{key: key, entry: item})
		}
		shard.mu.RUnlock()
	}
	return entries
}

func recordFromVersion(node *version) Record {
	return Record{
		Key:      node.key,
		Value:    node.value,
		Sequence: node.sequence,
		Deleted:  node.deleted,
	}
}
