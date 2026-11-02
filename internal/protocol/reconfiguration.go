package protocol

import "errors"

var (
	ErrColdPlanStale     = errors.New("cold reconfiguration plan is stale")
	ErrColdPlanPreempted = errors.New("cold reconfiguration preempted by hot work")
	ErrIrreversible      = errors.New("operation already crossed irreversible authority transfer")
)

// WorkPriority ranks scheduler work. Higher wins.
type WorkPriority uint8

const (
	PriorityGC WorkPriority = iota + 1
	PriorityCold
	PriorityHot
	PriorityRecovery
)

func HigherPriority(incoming, current WorkPriority) bool { return incoming > current }

type ColdPlanState uint8

const (
	ColdTrial ColdPlanState = iota
	ColdExecuting
	ColdPreemptRequested
	ColdAborted
	ColdComplete
)

// ColdReconfiguration wraps a speculative balloon transition. A hot split of
// any vnode touched by the plan preempts it. Completed pair-to-pair transfers
// are never rolled back; the next balloon starts from the new current state.
type ColdReconfiguration struct {
	Plan       TransitionPlan
	State      ColdPlanState
	Touched    map[VNodeID]struct{}
	HotEpoch   uint64
	BaseDigest [32]byte
}

func NewColdReconfiguration(plan TransitionPlan) *ColdReconfiguration {
	touched := make(map[VNodeID]struct{})
	for _, op := range plan.Add {
		touched[op.VNode] = struct{}{}
	}
	for _, op := range plan.Move {
		touched[op.VNode] = struct{}{}
	}
	for _, op := range plan.Transfers {
		touched[op.From.VNode] = struct{}{}
		touched[op.To.VNode] = struct{}{}
	}
	for _, op := range plan.Retire {
		touched[op.VNode] = struct{}{}
	}
	return &ColdReconfiguration{
		Plan:       plan,
		State:      ColdTrial,
		Touched:    touched,
		HotEpoch:   plan.HotEpoch,
		BaseDigest: plan.BaseDigest,
	}
}

func (c *ColdReconfiguration) Start(currentDigest [32]byte, hotEpoch uint64) error {
	if currentDigest != c.BaseDigest || hotEpoch != c.HotEpoch {
		c.State = ColdAborted
		return ErrColdPlanStale
	}
	c.State = ColdExecuting
	return nil
}

// OnHotSplit invalidates the cold plan when the hot vnode is touched by it.
func (c *ColdReconfiguration) OnHotSplit(vnode VNodeID, newHotEpoch uint64) bool {
	if _, touches := c.Touched[vnode]; !touches {
		return false
	}
	c.HotEpoch = newHotEpoch
	if c.State == ColdComplete || c.State == ColdAborted {
		return false
	}
	c.State = ColdPreemptRequested
	return true
}

// PreemptionAction describes what an executor should do with the currently
// running zone handoff when a higher-priority hot event arrives.
type PreemptionAction uint8

const (
	Continue PreemptionAction = iota
	AbortAndRelease
	FinishIrreversibleThenStop
)

// DecidePreemption keeps completed authority transfers and aborts reversible
// cold handoffs. Never rolls back a durable transfer.
func DecidePreemption(m *Move, cold *ColdReconfiguration) PreemptionAction {
	if cold == nil || cold.State != ColdPreemptRequested || m == nil {
		return Continue
	}
	switch m.State {
	case IntentPersisted, Activated, Draining, Done:
		return FinishIrreversibleThenStop
	default:
		return AbortAndRelease
	}
}
