package store

import "time"

const (
	DefaultShards      = 64
	DefaultMemoryLimit = uint64(128 << 20)
	MaxSnapshotTTL     = 30 * time.Second
)

type Config struct {
	Shards      int
	MemoryLimit uint64
	SnapshotTTL time.Duration
}

func (c Config) normalized() Config {
	if c.Shards <= 0 {
		c.Shards = DefaultShards
	}
	if c.MemoryLimit == 0 {
		c.MemoryLimit = DefaultMemoryLimit
	}
	if c.SnapshotTTL <= 0 || c.SnapshotTTL > MaxSnapshotTTL {
		c.SnapshotTTL = MaxSnapshotTTL
	}
	return c
}
