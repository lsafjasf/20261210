package volreplace

import (
	"errors"
	"fmt"
	"time"
)

const (
	// MaxTempRatio is a hard product limit: temporary data may never exceed
	// 20% of the target's allocated capacity.
	MaxTempRatio = 0.20

	// MaxCopyBandwidthShare leaves at least 70% of the configured baseline
	// write bandwidth for application traffic while migration is active.
	MaxCopyBandwidthShare = 0.30
)

type Mode string

const (
	ModeParallel    Mode = "parallel"
	ModeProgressive Mode = "progressive"
)

func (m Mode) Valid() bool {
	return m == ModeParallel || m == ModeProgressive
}

type State int32

const (
	StateIdle State = iota
	StateMigrating
	StateSwitched
	StateRetired
	StateFailed
	StateClosed
)

func (s State) String() string {
	switch s {
	case StateIdle:
		return "idle"
	case StateMigrating:
		return "migrating"
	case StateSwitched:
		return "switched"
	case StateRetired:
		return "retired"
	case StateFailed:
		return "failed"
	case StateClosed:
		return "closed"
	default:
		return fmt.Sprintf("state(%d)", s)
	}
}

type Config struct {
	Mode Mode

	// BlockSize is the unit for copy progress and read promotion. The default
	// is 64 KiB.
	BlockSize int64

	// Retention keeps the old volume attached and unmodified for this long
	// after cutover. The product default is two hours.
	Retention time.Duration

	// CutoverTimeout bounds the control-plane transition. The product default
	// is 15 seconds.
	CutoverTimeout time.Duration

	// AutoCleanup closes the old volume when Retention expires.
	AutoCleanup bool

	// CopyBytesPerSecond throttles the background copier. Zero means no
	// explicit throttle. When BaselineBytesPerSecond is set, the copy rate is
	// capped at 30% of that baseline.
	CopyBytesPerSecond int64

	// BaselineBytesPerSecond is the observed application write bandwidth
	// before migration. Setting it activates the 70% throughput floor.
	BaselineBytesPerSecond int64
}

func (c Config) normalized() Config {
	if c.Mode == "" {
		c.Mode = ModeParallel
	}
	if c.BlockSize == 0 {
		c.BlockSize = 64 << 10
	}
	if c.Retention == 0 {
		c.Retention = 2 * time.Hour
	}
	if c.CutoverTimeout == 0 {
		c.CutoverTimeout = 15 * time.Second
	}
	if c.CopyBytesPerSecond < 0 {
		c.CopyBytesPerSecond = 0
	}
	if c.BaselineBytesPerSecond < 0 {
		c.BaselineBytesPerSecond = 0
	}
	return c
}

func (c Config) validate() error {
	if !c.Mode.Valid() {
		return fmt.Errorf("%w: %q", ErrInvalidConfig, c.Mode)
	}
	if c.BlockSize < 0 {
		return fmt.Errorf("%w: block size must be positive", ErrInvalidConfig)
	}
	if c.Retention < 0 {
		return fmt.Errorf("%w: retention must not be negative", ErrInvalidConfig)
	}
	if c.CutoverTimeout <= 0 {
		return fmt.Errorf("%w: cutover timeout must be positive", ErrInvalidConfig)
	}
	if c.BaselineBytesPerSecond > 0 {
		limit := int64(float64(c.BaselineBytesPerSecond) * MaxCopyBandwidthShare)
		if c.CopyBytesPerSecond > limit {
			return fmt.Errorf(
				"%w: copy rate %d exceeds 30%% of baseline %d",
				ErrInvalidConfig, c.CopyBytesPerSecond, c.BaselineBytesPerSecond,
			)
		}
	}
	return nil
}

func (c Config) effectiveCopyRate() int64 {
	if c.BaselineBytesPerSecond > 0 {
		limit := int64(float64(c.BaselineBytesPerSecond) * MaxCopyBandwidthShare)
		if c.CopyBytesPerSecond == 0 || c.CopyBytesPerSecond > limit {
			return limit
		}
	}
	return c.CopyBytesPerSecond
}

type Snapshot struct {
	State State
	Mode  Mode

	BlocksTotal  int64
	BlocksCopied int64
	BytesTotal   int64
	BytesCopied  int64

	ReadCount  int64
	WriteCount int64
	CopyBytes  int64

	TempBytes int64
	TempLimit int64

	CopyBytesPerSecond int64

	StartedAt       time.Time
	SwitchedAt      time.Time
	RetainedUntil   time.Time
	CutoverDuration time.Duration

	LastError string
}

func (s Snapshot) Ready() bool {
	return s.BytesCopied >= s.BytesTotal
}

var (
	ErrInvalidConfig   = errors.New("invalid migration configuration")
	ErrAlreadyStarted  = errors.New("migration already started")
	ErrNotStarted      = errors.New("migration not started")
	ErrNotReady        = errors.New("migration has not copied all blocks")
	ErrNotMigrating    = errors.New("migration is not in progress")
	ErrRetentionActive = errors.New("old volume retention period has not expired")
	ErrMigrationFailed = errors.New("migration failed")
	ErrTargetTooSmall  = errors.New("target volume is smaller than source volume")
)
