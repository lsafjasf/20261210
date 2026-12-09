package logiso

import (
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

// Config tunes the isolated logger. Zero values fall back to safe defaults.
type Config struct {
	// DurableQueue is the buffered-channel depth of the audit lane.
	DurableQueue int
	// DroppableQueue is the buffered-channel depth of the best-effort lane.
	DroppableQueue int
	// TotalMemoryBytes caps memory of all in-flight buffered entries.
	TotalMemoryBytes int64
	// AuditMemoryBytes caps the durable lane's share of that memory.
	AuditMemoryBytes int64
	// MinDurableLevel: entries at or above this level take the durable lane.
	// Everything below it is droppable. Defaults to LevelAudit.
	MinDurableLevel Level
	// WriteRetry is the backoff used when a durable sink write fails.
	WriteRetry time.Duration
}

func (c *Config) withDefaults() Config {
	d := *c
	if d.DurableQueue <= 0 {
		d.DurableQueue = 4096
	}
	if d.DroppableQueue <= 0 {
		d.DroppableQueue = 8192
	}
	if d.TotalMemoryBytes <= 0 {
		d.TotalMemoryBytes = DefaultTotalMemoryBytes
	}
	if d.AuditMemoryBytes <= 0 || d.AuditMemoryBytes > d.TotalMemoryBytes {
		d.AuditMemoryBytes = DefaultAuditMemoryBytes
		if d.AuditMemoryBytes > d.TotalMemoryBytes {
			d.AuditMemoryBytes = d.TotalMemoryBytes
		}
	}
	if d.MinDurableLevel <= 0 {
		d.MinDurableLevel = LevelAudit
	}
	if d.WriteRetry <= 0 {
		d.WriteRetry = 10 * time.Millisecond
	}
	return d
}

// Stats is a point-in-time snapshot of pipeline counters.
type Stats struct {
	DurableEnqueued   uint64
	DurableDelivered  uint64
	DroppableAccepted uint64
	DroppableDropped  uint64
	SinkWriteErrors   uint64
	Switches          uint64
	DurableMemoryUsed int64
	DroppableMemory   int64
	PeakMemory        int64
}

// Logger runs two resource-isolated pipelines over a shared sink that can be
// swapped online without losing durable entries.
type Logger struct {
	cfg Config

	durableCh   chan laneItem
	droppableCh chan laneItem
	controlCh   chan controlMsg

	totalGate   *memGate
	auditGate   *memGate
	dropGate    *memGate
	dropWorkers int

	sequence atomic.Uint64
	closed   atomic.Bool

	enqueued  atomic.Uint64
	delivered atomic.Uint64
	accepted  atomic.Uint64
	dropped   atomic.Uint64
	writeErr  atomic.Uint64
	switches  atomic.Uint64

	wg sync.WaitGroup
}

type controlKind int

const (
	ctrlSwitch controlKind = iota
	ctrlFlush
	ctrlClose
)

type controlMsg struct {
	kind controlKind
	sink Sink
	done chan struct{}
}

// New builds a logger writing initial entries to sink.
func New(sink Sink, cfg Config) *Logger {
	c := cfg.withDefaults()
	if sink == nil {
		panic("logiso: nil sink")
	}
	l := &Logger{
		cfg:         c,
		durableCh:   make(chan laneItem, c.DurableQueue),
		droppableCh: make(chan laneItem, c.DroppableQueue),
		controlCh:   make(chan controlMsg, 16),
		totalGate:   newMemGate(c.TotalMemoryBytes),
		auditGate:   newMemGate(c.AuditMemoryBytes),
		dropGate:    newMemGate(c.TotalMemoryBytes - c.AuditMemoryBytes),
	}
	l.dropWorkers = l.droppableWorkers()
	l.wg.Add(1 + l.dropWorkers)
	go l.durableWorker(sink)
	for i := 0; i < l.dropWorkers; i++ {
		go l.droppableWorker(sink)
	}
	go l.controlLoop()
	return l
}

// controlLoop serializes barrier commands and fans them out to every lane in
// order. A switch is only acknowledged once each lane has drained everything
// accepted before the switch, guaranteeing no durable entry is lost.
func (l *Logger) controlLoop() {
	for msg := range l.controlCh {
		durableDone := make(chan struct{})
		l.durableCh <- laneItem{isCtrl: true, ctrl: controlMsg{kind: msg.kind, sink: msg.sink, done: durableDone}}
		done := []chan struct{}{durableDone}
		for i := 0; i < l.droppableWorkers(); i++ {
			d := make(chan struct{})
			l.droppableCh <- laneItem{isCtrl: true, ctrl: controlMsg{kind: msg.kind, sink: msg.sink, done: d}}
			done = append(done, d)
		}
		for _, d := range done {
			<-d
		}
		if msg.kind == ctrlSwitch {
			l.switches.Add(1)
		}
		if msg.done != nil {
			close(msg.done)
		}
		if msg.kind == ctrlClose {
			return
		}
	}
}

func (l *Logger) droppableWorkers() int {
	n := runtime.NumCPU()
	if n < 3 {
		n = 3
	}
	return n - 2
}
