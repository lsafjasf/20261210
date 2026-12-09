package hotpatch

import "errors"

var (
	// ErrUnhealthyGeneration rejects promotion of a generation whose health
	// check currently fails.
	ErrUnhealthyGeneration = errors.New("hotpatch: generation is unhealthy")
	// ErrRollbackTimeout means the rollback target did not become healthy
	// inside the configured rollback window.
	ErrRollbackTimeout = errors.New("hotpatch: rollback timed out waiting for healthy generation")
	// ErrShadowTimeout wraps a shadow invocation killed by its time budget.
	ErrShadowTimeout = errors.New("hotpatch: shadow invocation timed out")
)
