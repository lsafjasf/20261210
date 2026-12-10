package rangeconverge

import (
	"sort"
	"sync"
)

type MemTable struct {
	mu   sync.RWMutex
	data map[string]Entry
}

func NewMemTable() *MemTable {
	return &MemTable{data: make(map[string]Entry)}
}

func (table *MemTable) Put(entry Entry) {
	key := string(entry.Key)
	table.mu.Lock()
	table.data[key] = entry
	table.mu.Unlock()
}

func (table *MemTable) Reset() {
	table.mu.Lock()
	table.data = make(map[string]Entry)
	table.mu.Unlock()
}

func (table *MemTable) Len() int {
	table.mu.RLock()
	defer table.mu.RUnlock()
	return len(table.data)
}

func (table *MemTable) SortedEntries() []Entry {
	table.mu.RLock()
	entries := make([]Entry, 0, len(table.data))
	for _, entry := range table.data {
		entries = append(entries, entry)
	}
	table.mu.RUnlock()
	sort.Slice(entries, func(i, j int) bool {
		return compareBytes(entries[i].Key, entries[j].Key) < 0
	})
	return entries
}
