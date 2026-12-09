package logiso

import "time"

// Level represents the severity of a log entry. Numeric values are ordered so
// that a higher level is more important.
type Level int

const (
	LevelDebug Level = iota
	LevelInfo
	LevelWarn
	LevelError
	LevelAudit
)

// String returns the canonical uppercase name of the level.
func (l Level) String() string {
	switch l {
	case LevelDebug:
		return "DEBUG"
	case LevelInfo:
		return "INFO"
	case LevelWarn:
		return "WARN"
	case LevelError:
		return "ERROR"
	case LevelAudit:
		return "AUDIT"
	default:
		return "UNKNOWN"
	}
}

// Entry is a single log record moving through an isolated pipeline lane.
type Entry struct {
	Time     time.Time
	Level    Level
	Message  string
	Fields   map[string]any
	Sequence uint64
	Size     int
}

// Sink is the destination of log entries. Implementations must be safe for
// concurrent calls to Write and Close.
type Sink interface {
	Write(Entry) error
	Close() error
}

// SinkFunc adapts a plain function into a Sink.
type SinkFunc func(Entry) error

func (f SinkFunc) Write(e Entry) error { return f(e) }

func (f SinkFunc) Close() error { return nil }
