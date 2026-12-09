package logiso

import (
	"errors"
	"strconv"
	"time"
)

// ErrClosed is returned when logging into a closed pipeline.
var ErrClosed = errors.New("logiso: logger closed")

// Log routes one entry to the resource-isolated pipeline.
//
// Entries at or above MinDurableLevel take the durable lane: they are never
// dropped and apply bounded backpressure if a slow destination exhausts the
// lane's memory budget. Lower-level entries take the droppable lane and are
// rejected immediately (returning false) when its buffer is full.
func (l *Logger) Log(level Level, message string, fields map[string]any) (admitted bool) {
	if l.closed.Load() {
		return false
	}
	e := Entry{
		Time:     time.Now(),
		Level:    level,
		Message:  message,
		Fields:   fields,
		Sequence: l.sequence.Add(1),
	}
	e.Size = entrySize(e)

	if level >= l.cfg.MinDurableLevel {
		return l.enqueueDurable(e)
	}
	return l.enqueueDroppable(e)
}

func (l *Logger) enqueueDurable(e Entry) bool {
	size := int64(e.Size)
	// Total gate first, then the lane share, so the two lanes cannot starve
	// each other while the global 256 MiB ceiling stays absolute.
	l.totalGate.acquire(size)
	l.auditGate.acquire(size)
	l.durableCh <- laneItem{entry: e}
	l.enqueued.Add(1)
	return true
}

func (l *Logger) enqueueDroppable(e Entry) bool {
	size := int64(e.Size)
	if !l.totalGate.tryAcquire(size) || !l.dropGate.tryAcquire(size) {
		// Roll back whichever reservation may have succeeded.
		l.totalGate.rollback(size)
		l.dropGate.rollback(size)
		l.dropped.Add(1)
		return false
	}
	select {
	case l.droppableCh <- laneItem{entry: e}:
		l.accepted.Add(1)
		return true
	default:
		// Buffer full: release reservations immediately and drop. Low-level
		// loss is acceptable and keeps request goroutines non-blocking.
		l.releaseDroppable(e)
		l.dropped.Add(1)
		return false
	}
}

// SwitchSink atomically installs a new destination online. It blocks until
// every entry accepted before the call has been handed to the old sink and no
// later entry can reach it, so the audit trail stays complete across swaps.
func (l *Logger) SwitchSink(sink Sink) error {
	if sink == nil {
		return errors.New("logiso: nil sink")
	}
	if l.closed.Load() {
		return ErrClosed
	}
	done := make(chan struct{})
	l.controlCh <- controlMsg{kind: ctrlSwitch, sink: sink, done: done}
	<-done
	return nil
}

// Flush waits for every currently accepted entry to reach its sink.
func (l *Logger) Flush() error {
	if l.closed.Load() {
		return ErrClosed
	}
	done := make(chan struct{})
	l.controlCh <- controlMsg{kind: ctrlFlush, done: done}
	<-done
	return nil
}

// Close drains both lanes, flushes in-flight entries and stops the workers.
func (l *Logger) Close() error {
	if l.closed.Swap(true) {
		return ErrClosed
	}
	done := make(chan struct{})
	l.controlCh <- controlMsg{kind: ctrlClose, done: done}
	<-done
	close(l.durableCh)
	close(l.droppableCh)
	l.wg.Wait()
	close(l.controlCh)
	return nil
}

// Stats returns a consistent snapshot of pipeline counters and memory use.
func (l *Logger) Stats() Stats {
	return Stats{
		DurableEnqueued:   l.enqueued.Load(),
		DurableDelivered:  l.delivered.Load(),
		DroppableAccepted: l.accepted.Load(),
		DroppableDropped:  l.dropped.Load(),
		SinkWriteErrors:   l.writeErr.Load(),
		Switches:          l.switches.Load(),
		DurableMemoryUsed: l.auditGate.used(),
		DroppableMemory:   l.dropGate.used(),
		PeakMemory:        l.totalGate.peakUsed(),
	}
}

// entrySize is a conservative byte estimate used for memory accounting.
func entrySize(e Entry) int {
	n := 64 + len(e.Message) + len(e.Level.String())
	for k, v := range e.Fields {
		n += len(k) + 16
		switch val := v.(type) {
		case string:
			n += len(val)
		case []byte:
			n += len(val)
		default:
			n += len(strconv.FormatInt(int64(len(k)), 10)) + 8
		}
	}
	return n
}

// Debug through Audit are ergonomic wrappers around Log.
func (l *Logger) Debug(msg string, fields map[string]any) bool {
	return l.Log(LevelDebug, msg, fields)
}

func (l *Logger) Info(msg string, fields map[string]any) bool {
	return l.Log(LevelInfo, msg, fields)
}

func (l *Logger) Warn(msg string, fields map[string]any) bool {
	return l.Log(LevelWarn, msg, fields)
}

func (l *Logger) Error(msg string, fields map[string]any) bool {
	return l.Log(LevelError, msg, fields)
}

func (l *Logger) Audit(msg string, fields map[string]any) bool {
	return l.Log(LevelAudit, msg, fields)
}
