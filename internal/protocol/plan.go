package protocol

import (
	"errors"
	"fmt"
	"time"
)

type PlanReason uint8

const (
	ReasonNone PlanReason = iota
	ReasonMoveHost
	ReasonHotSplit
	ReasonRegionalAdd
	// Values are persisted in JoinIntent.Plan; retired values are not reused.
	ReasonColdBalloon PlanReason = 6
)

func (r PlanReason) String() string {
	switch r {
	case ReasonMoveHost:
		return "MOVE_HOST"
	case ReasonHotSplit:
		return "HOT_SPLIT"
	case ReasonRegionalAdd:
		return "REGIONAL_ADD"
	case ReasonColdBalloon:
		return "COLD_BALLOON"
	default:
		return "NONE"
	}
}

// TopologyPlan is the only value a planner may produce. It has no Start()
// and must not mutate V_active. Changes are a prediction: ValidatePlan
// overwrites them from actual XOR on a copy of the current View.
type TopologyPlan struct {
	BaseDigest [32]byte
	Region     Prefix
	Donor      VNodeID
	Add        []VNodeDescriptor
	Remove     []string
	Changes    []ZoneChange
	Reason     PlanReason
}

func (p TopologyPlan) Delta() Delta {
	return Delta{BaseDigest: p.BaseDigest, Add: p.Add, Remove: p.Remove}
}

// Plan is TopologyPlan plus optional certificates. Kept so existing tests
// compile; new code should use TopologyPlan.
type Plan struct {
	TopologyPlan
	Certificates []string
}

type ZoneChange struct {
	Zone      ZoneKey
	OldOwner  VNodeID
	NewOwner  VNodeID
	Items     int64
	Bytes     int64
	WriteFast float64
	WriteSlow float64
}

type ZoneStats struct {
	Zone      ZoneKey
	Items     int64
	Bytes     int64
	WriteFast float64
	WriteSlow float64
	ETA       time.Duration
}

func (z ZoneStats) heat() Heat {
	return Heat{Zone: z.Zone, Writes: z.WriteFast, Items: z.Items}
}

func (z ZoneStats) ID() ID {
	if !z.Zone.ID.IsZero() {
		return z.Zone.ID
	}
	id, _ := ZoneID(z.Zone.Collection, z.Zone.Location)
	return id
}

// PlannerVNode is the local vnode the planner is allowed to inspect.
type PlannerVNode struct {
	ID   VNodeID
	Name string
	Host string
}

// PlannerContext is the only world a production planner may observe.
// AllMachines / AllVNodes / GlobalLoads are not part of this interface
// and must not exist on production planner inputs.
type PlannerContext interface {
	LocalMachine() MachineState
	LocalVNode() PlannerVNode
	RegionMembership(prefix Prefix) []VNodeDescriptor
	ResourceOffers() []Offer
}

var (
	ErrStalePlan             = errors.New("stale topology plan")
	ErrExternalSteal         = errors.New("plan would steal from a vnode outside its guarantee")
	ErrSafeSplitInsufficient = errors.New("donor-only safe split cannot meet target")
	ErrAtomicOverload        = errors.New("atomic zone overload")

	// Cold compaction (mesh.Service.Compact) reports these; callers treat both
	// as "nothing to do now" rather than as failures.
	ErrNoBetterConfiguration = errors.New("no better cold configuration")
	ErrColdPlanPreempted     = errors.New("cold reconfiguration preempted by hot work")
)

// ValidatedPlan is TopologyPlan after XOR recomputation. The planner's
// predicted Changes are never trusted.
type ValidatedPlan struct {
	Plan    TopologyPlan
	Current *View
	Next    *View
	Changes []ZoneChange
}

func ValidatePlan(current *View, plan TopologyPlan, zones []ZoneStats) (*ValidatedPlan, error) {
	if current == nil {
		return nil, fmt.Errorf("nil view")
	}
	if plan.BaseDigest != [32]byte{} && plan.BaseDigest != current.Digest {
		return nil, fmt.Errorf("%w: digest mismatch", ErrStalePlan)
	}
	plan.BaseDigest = current.Digest
	next, err := Apply(current, plan.Delta())
	if err != nil {
		return nil, err
	}
	var changes []ZoneChange
	for _, stats := range zones {
		z := stats.Zone
		if z.ID.IsZero() {
			z.ID = stats.ID()
		}
		old := current.Owner(z.ID)
		neu := next.Owner(z.ID)
		if old == neu {
			continue
		}
		ch := ZoneChange{Zone: z, OldOwner: old, NewOwner: neu, Items: stats.Items, Bytes: stats.Bytes, WriteFast: stats.WriteFast, WriteSlow: stats.WriteSlow}
		changes = append(changes, ch)
	}
	plan.Changes = changes
	if err := checkGuarantee(plan, current, next); err != nil {
		return nil, err
	}
	return &ValidatedPlan{Plan: plan, Current: current, Next: next, Changes: changes}, nil
}

// checkGuarantee proves the domain on the complete key space. Existing-row
// checks would miss future zones and duplicate what cell containment proves.
func checkGuarantee(plan TopologyPlan, current, next *View) error {
	var allowed Region
	switch plan.Reason {
	case ReasonHotSplit:
		if len(plan.Add) != 1 {
			return fmt.Errorf("%w: hot split adds exactly one vnode", ErrExternalSteal)
		}
		forkBit, ok := SingleDiffBit(plan.Donor, plan.Add[0].ID)
		if !ok {
			return fmt.Errorf("%w: hot split address must flip exactly one donor bit", ErrExternalSteal)
		}
		guard := Guard(current, plan.Donor)
		if forkBit < guard {
			return fmt.Errorf("%w: fork bit %d is below guard %d", ErrExternalSteal, forkBit, guard)
		}
		canonical, canonicalErr := HotSplitAddress(plan.Donor, forkBit)
		if canonicalErr != nil || canonical != plan.Add[0].ID {
			return fmt.Errorf("%w: non-canonical hot split address", ErrExternalSteal)
		}
		var err error
		allowed, err = Cell(current, current.NameOf(plan.Donor))
		if err != nil {
			return fmt.Errorf("%w: donor absent", ErrExternalSteal)
		}
	case ReasonRegionalAdd:
		if plan.Region.Bits > Size*8 {
			return ErrExternalSteal
		}
		closed := false
		for _, node := range current.Active {
			closed = closed || plan.Region.Contains(node.ID)
		}
		if !closed {
			return fmt.Errorf("%w: region has no existing owner", ErrExternalSteal)
		}
		for bit := uint8(0); bit < plan.Region.Bits; bit++ {
			allowed.Mask = SetBit(allowed.Mask, bit, 1)
			allowed.Value = SetBit(allowed.Value, bit, Bit(plan.Region.ID, bit))
		}
	default:
		return nil
	}
	if len(plan.Remove) != 0 {
		return ErrExternalSteal
	}
	for _, added := range plan.Add {
		cell, err := Cell(next, added.Name)
		if err != nil {
			return err
		}
		inside, ok := allowed.Intersect(cell)
		if !ok || inside != cell {
			return fmt.Errorf("%w: cell of %s exceeds planned region", ErrExternalSteal, added.Name)
		}
	}
	return nil
}

const siblingCorrelationPenalty = 1e12

// ScoreOffer ranks a destination host. Disk, write headroom, network, residual
// and a penalty for co-locating correlated sibling leaves all participate.
// This is plan-only: it never rewrites owner().
func ScoreOffer(o Offer, hotSiblingsOnHost int) float64 {
	if o.AvailableDisk <= 0 {
		return -1e18
	}
	return float64(o.AvailableDisk) +
		float64(o.AvailableWrite) +
		float64(o.AvailableNetwork) -
		float64(o.Residual)*2 -
		float64(o.ActiveHandoffs)*1e6 -
		float64(hotSiblingsOnHost)*siblingCorrelationPenalty
}

func Siblings(a, b ZoneKey) bool {
	if a.Collection != b.Collection || a.Location == b.Location {
		return false
	}
	pa, oka := a.Parent()
	pb, okb := b.Parent()
	return oka && okb && pa.Location == pb.Location && pa.Collection == pb.Collection
}

// AssignHosts greedily places zones onto offers. Correlated siblings avoid
// sharing a machine when another legal host exists.
func AssignHosts(offers []Offer, zones []ZoneKey) []MachineID {
	hosts := make([]MachineID, len(zones))
	placed := make(map[MachineID][]ZoneKey)
	for i, z := range zones {
		best := -1
		bestScore := -1e18
		for j, o := range offers {
			if o.AvailableDisk <= 0 {
				continue
			}
			sibs := 0
			for _, other := range placed[o.MachineID] {
				if Siblings(z, other) {
					sibs++
				}
			}
			s := ScoreOffer(o, sibs)
			if best < 0 || s > bestScore {
				best, bestScore = j, s
			}
		}
		if best < 0 {
			continue
		}
		hosts[i] = offers[best].MachineID
		placed[offers[best].MachineID] = append(placed[offers[best].MachineID], z)
	}
	return hosts
}

// BestDiskHost is the naive baseline: roomiest disk, residual donors skipped.
func BestDiskHost(offers []Offer) (Offer, bool) {
	return BestDiskOffer(offers)
}

// Heat is write/item pressure of one zone the donor currently owns.
type Heat struct {
	Zone   ZoneKey
	Writes float64
	Items  int64
}

// SelectRelief picks the hottest current leaves until donorWrites - sum is
// at or below target. Parents and cooler siblings stay put: the controller
// does not wait to peel the whole subtree once write pressure is resolved.
func SelectRelief(zones []Heat, donorWrites, target float64) []ZoneKey {
	if donorWrites <= target || len(zones) == 0 {
		return nil
	}
	remaining := append([]Heat(nil), zones...)
	var selected []ZoneKey
	writes := donorWrites
	for writes > target && len(remaining) > 0 {
		leaf := hottestLeaf(remaining)
		if leaf < 0 {
			break
		}
		pick := remaining[leaf]
		selected = append(selected, pick.Zone)
		writes -= pick.Writes
		remaining = append(remaining[:leaf], remaining[leaf+1:]...)
	}
	return selected
}

func hottestLeaf(zones []Heat) int {
	best := -1
	for i, z := range zones {
		if !isLeafAmong(z.Zone, zones) {
			continue
		}
		if best < 0 ||
			z.Writes > zones[best].Writes ||
			(z.Writes == zones[best].Writes && z.Zone.Location > zones[best].Zone.Location) {
			best = i
		}
	}
	return best
}

func isLeafAmong(z ZoneKey, among []Heat) bool {
	for _, o := range among {
		if z.IsAncestorOf(o.Zone) {
			return false
		}
	}
	return true
}
