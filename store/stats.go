package store

type Stats struct {
	Keys              int64  `json:"keys"`
	Versions          int64  `json:"versions"`
	MemoryBytes       uint64 `json:"memory_bytes"`
	MemoryLimitBytes  uint64 `json:"memory_limit_bytes"`
	ActiveSnapshots   int    `json:"active_snapshots"`
	SnapshotsCreated  uint64 `json:"snapshots_created"`
	SnapshotsExpired  uint64 `json:"snapshots_expired"`
	Compactions       uint64 `json:"compactions"`
	CompactedVersions uint64 `json:"compacted_versions"`
	FreedBytes        uint64 `json:"freed_bytes"`
	Writes            uint64 `json:"writes"`
	Reads             uint64 `json:"reads"`
	ScanRecords       uint64 `json:"scan_records"`
}

func (db *DB) Stats() Stats {
	return Stats{
		Keys:              db.keys.Load(),
		Versions:          db.versions.Load(),
		MemoryBytes:       db.memBytes.Load(),
		MemoryLimitBytes:  db.config.MemoryLimit,
		ActiveSnapshots:   db.ActiveSnapshots(),
		SnapshotsCreated:  db.snapshotsCreated.Load(),
		SnapshotsExpired:  db.snapshotsExpired.Load(),
		Compactions:       db.compactions.Load(),
		CompactedVersions: db.compactedVersions.Load(),
		FreedBytes:        db.freedBytes.Load(),
		Writes:            db.writes.Load(),
		Reads:             db.reads.Load(),
		ScanRecords:       db.scanRecords.Load(),
	}
}
