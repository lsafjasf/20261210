package store

import "errors"

var (
	ErrClosed          = errors.New("snapstore: database is closed")
	ErrInvalidKey      = errors.New("snapstore: invalid key")
	ErrInvalidRange    = errors.New("snapstore: invalid scan range")
	ErrKeyNotFound     = errors.New("snapstore: key not found")
	ErrMemoryLimit     = errors.New("snapstore: memory limit reached")
	ErrScanLimit       = errors.New("snapstore: invalid scan limit")
	ErrSnapshotClosed  = errors.New("snapstore: snapshot is closed")
	ErrSnapshotExpired = errors.New("snapstore: snapshot has expired")
	ErrSnapshotMissing = errors.New("snapstore: snapshot not found")
)
