package logsv

import (
	"errors"
	"os"
	"sync"
	"time"
)

var (
	ErrNotFound = errors.New("logsv: key not found")
	ErrClosed   = errors.New("logsv: store closed")
)

// indexEntry points at the live location of one key.
type indexEntry struct {
	segID     uint64
	offset    int64
	totalLen  int32 // encoded record length on disk
	expiresAt int64 // unix nano, 0 = never
}

func (e *indexEntry) expired(now int64) bool {
	return e.expiresAt != 0 && now >= e.expiresAt
}

const numShards = 256

type shard struct {
	mu sync.RWMutex
	m  map[string]*indexEntry
}

// Options tunes the store. Zero values pick defaults.
type Options struct {
	// SegmentMaxBytes triggers rotation of the active segment. Default 64MiB.
	SegmentMaxBytes int64
	// SyncWrites fsyncs every write when true. Default false (background sync).
	SyncWrites bool
	// LargeValueThreshold: values at or above this size are managed by the
	// generational collector. Default 4KiB.
	LargeValueThreshold int
	// GCInterval: upper bound on how long garbage may linger before the
	// periodic collector considers a pass. Default 30s (well under 5min).
	GCInterval time.Duration
	// DiskBudgetRatio: collector keeps segment bytes <= live bytes * ratio.
	// Default 1.20 (hard SLO is 1.25).
	DiskBudgetRatio float64
	// YoungGarbageRatio / OldGarbageRatio: minimum garbage ratio before a
	// segment of that generation becomes a collection candidate.
	// Defaults 0.10 (young) and 0.50 (old).
	YoungGarbageRatio float64
	OldGarbageRatio   float64
}

func (o Options) withDefaults() Options {
	out := o
	if out.SegmentMaxBytes <= 0 {
		out.SegmentMaxBytes = 64 << 20
	}
	if out.LargeValueThreshold <= 0 {
		out.LargeValueThreshold = 4 << 10
	}
	if out.GCInterval <= 0 {
		out.GCInterval = 30 * time.Second
	}
	if out.DiskBudgetRatio <= 0 {
		out.DiskBudgetRatio = 1.20
	}
	if out.YoungGarbageRatio <= 0 {
		out.YoungGarbageRatio = 0.10
	}
	if out.OldGarbageRatio <= 0 {
		out.OldGarbageRatio = 0.50
	}
	return out
}

// Store is a log-structured value store with generational GC of large
// values. Safe for concurrent use.
type Store struct {
	dir  string
	opts Options

	shards [numShards]shard

	mu       sync.RWMutex // guards active segment + segment registry
	active   *segment
	gcActive *segment            // old-generation output segment for GC
	segments map[uint64]*segment // all known segments, incl. sealed
	nextID   uint64

	closed  chan struct{}
	closeMu sync.Mutex
	isClose bool
	wg      sync.WaitGroup

	gcTrigger chan struct{}

	gcMu  sync.Mutex // serializes collection passes
	gcBuf []byte     // reusable encode buffer for the collector

	stats storeStats
}

// Open opens (or creates) a store rooted at dir.
func Open(dir string, opts *Options) (*Store, error) {
	o := Options{}.withDefaults()
	if opts != nil {
		o = opts.withDefaults()
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	s := &Store{
		dir:       dir,
		opts:      o,
		segments:  make(map[uint64]*segment),
		closed:    make(chan struct{}),
		gcTrigger: make(chan struct{}, 1),
	}
	s.stats.init()
	for i := range s.shards {
		s.shards[i].m = make(map[string]*indexEntry)
	}
	if err := s.recover(); err != nil {
		return nil, err
	}
	s.wg.Add(2)
	go s.gcLoop()
	go s.syncLoop()
	return s, nil
}

func (s *Store) shardOf(key string) *shard {
	h := fnv32(key)
	return &s.shards[h&(numShards-1)]
}

func fnv32(key string) uint32 {
	h := uint32(2166136261)
	for i := 0; i < len(key); i++ {
		h ^= uint32(key[i])
		h *= 16777619
	}
	return h
}

func nowNano() int64 { return time.Now().UnixNano() }
