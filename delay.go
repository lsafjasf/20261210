package rangeconverge

import "time"

// CompactionDelayPolicy encodes the acceptance policy: compaction may be
// deferred for ten minutes, but a table gate must prevent compaction when no
// minimum amount of table work exists.
type CompactionDelayPolicy struct {
	Limit     time.Duration
	MinTables int
	Now       func() time.Time
}

func NewCompactionDelayPolicy(limit time.Duration, minTables int) *CompactionDelayPolicy {
	return &CompactionDelayPolicy{
		Limit:     limit,
		MinTables: minTables,
		Now:       time.Now,
	}
}

func (policy *CompactionDelayPolicy) Due(lastProgress time.Time, tableCount int) bool {
	if policy == nil || tableCount < policy.MinTables {
		return false
	}
	now := policy.Now
	if now == nil {
		now = time.Now
	}
	return !now().Before(lastProgress.Add(policy.Limit))
}

func (policy *CompactionDelayPolicy) TableGateWorks(tableCount int) bool {
	return tableCount >= policy.MinTables
}
