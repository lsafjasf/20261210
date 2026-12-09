package engine

import "time"

// UnitView is an immutable snapshot of one execution unit.
type UnitView struct {
	ID        uint64     `json:"id"`
	OwnerID   string     `json:"owner_id"`
	ParentID  uint64     `json:"parent_id"`
	Name      string     `json:"name"`
	State     string     `json:"state"`
	Orphan    bool       `json:"orphan"`
	Submitted time.Time  `json:"submitted_at"`
	Started   time.Time  `json:"started_at"`
	Finished  time.Time  `json:"finished_at,omitempty"`
	AgeMs     int64      `json:"age_ms"`
	Children  []UnitView `json:"children"`
}

// OwnerView is an ownership scope with its full unit lineage subtree.
type OwnerView struct {
	OwnerID     string     `json:"owner_id"`
	Retired     bool       `json:"retired"`
	LiveUnits   int        `json:"live_units"`
	OrphanUnits int        `json:"orphan_units"`
	TotalUnits  int        `json:"total_units"`
	Units       []UnitView `json:"units"`
}

// Lineage is the full thread-belonging view: every owner with its units,
// plus engine-wide orphan counters for detached-execution detection.
type Lineage struct {
	CapturedAt         time.Time   `json:"captured_at"`
	Owners             []OwnerView `json:"owners"`
	PendingUnits       int         `json:"pending_units"`
	RunningUnits       int         `json:"running_units"`
	OrphanUnits        int         `json:"orphan_units"`
	OutstandingOrphans int         `json:"outstanding_orphans"`
	DetachedThreads    int         `json:"detached_threads"`
}

// LineageSnapshot builds a consistent point-in-time ownership view. Orphan
// units remain visible under their original owner (with orphan=true) until
// reclaimed, so detached execution is always attributable.
func (e *Engine) LineageSnapshot() Lineage {
	now := time.Now()
	e.mu.RLock()
	defer e.mu.RUnlock()

	out := Lineage{CapturedAt: now}
	index := make(map[uint64]*UnitView)

	// Pass 1: flat unit views and owner counters.
	for _, ow := range e.owners {
		ov := OwnerView{OwnerID: ow.id, Retired: ow.retired}
		for uid := range ow.units {
			u := e.units[uid]
			if u == nil {
				continue
			}
			view := &UnitView{
				ID: u.ID, OwnerID: u.OwnerID, ParentID: u.ParentID,
				Name: u.Name, State: u.State.String(), Orphan: u.State == StateOrphan,
				Submitted: u.Submitted, Started: u.Started, Finished: u.Finished,
				AgeMs: now.Sub(u.Submitted).Milliseconds(),
			}
			index[u.ID] = view
			ov.TotalUnits++
			if u.State == StateOrphan {
				ov.OrphanUnits++
				out.OrphanUnits++
			}
			if u.State == StatePending {
				out.PendingUnits++
			}
			if u.State == StateRunning {
				out.RunningUnits++
			}
			if u.State != StateDone {
				ov.LiveUnits++
			}
		}
		out.Owners = append(out.Owners, ov)
	}

	// Pass 2: link parent->child edges within the same owner; a missing or
	// foreign parent (finished/pruned) promotes the unit to a root.
	childrenOf := make(map[uint64][]*UnitView)
	rootsByOwner := make(map[string][]*UnitView)
	for _, v := range index {
		parent := index[v.ParentID]
		if v.ParentID != 0 && parent != nil && parent.OwnerID == v.OwnerID {
			childrenOf[v.ParentID] = append(childrenOf[v.ParentID], v)
		} else {
			rootsByOwner[v.OwnerID] = append(rootsByOwner[v.OwnerID], v)
		}
	}
	var build func(*UnitView) UnitView
	build = func(v *UnitView) UnitView {
		cp := *v
		for _, child := range childrenOf[v.ID] {
			cp.Children = append(cp.Children, build(child))
		}
		return cp
	}
	for i := range out.Owners {
		ov := &out.Owners[i]
		for _, root := range rootsByOwner[ov.OwnerID] {
			ov.Units = append(ov.Units, build(root))
		}
	}

	out.OutstandingOrphans = e.reap.outstandingOrphans()
	out.DetachedThreads = e.detachedCountLocked(index)
	return out
}

// detachedCountLocked reports live units whose owner scope is gone from the
// registry. With mandatory RegisterOwner-before-Submit this cannot occur;
// the check exists so any future regression is visible in the view.
func (e *Engine) detachedCountLocked(index map[uint64]*UnitView) int {
	detached := 0
	for _, v := range index {
		if _, ok := e.owners[v.OwnerID]; !ok {
			detached++
		}
	}
	return detached
}
