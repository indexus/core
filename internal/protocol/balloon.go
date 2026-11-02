package protocol

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"sort"
)

var (
	ErrNoBetterConfiguration = errors.New("no better cold configuration")
	ErrRegionTooLarge        = errors.New("region too large for exhaustive balloon trial")
)

// AuthorityHolder is the current write authority for a zone. Desired XOR owner
// and authority diverge during handoff; balloons compare both.
type AuthorityHolder struct {
	VNode   VNodeID
	Machine MachineID
}

// BalloonSnapshot is an exact, read-only regional snapshot. It grants no
// authority and locks nothing. CandidateAdds are optional deterministic vnode
// IDs the caller is willing to consider in the final geometry.
type BalloonSnapshot struct {
	Region        Prefix
	View          *View
	Zones         []ZoneStats
	Authorities   map[Key]AuthorityHolder
	Hosts         map[VNodeID]MachineID
	Offers        []ResourceOffer
	CandidateAdds []VNodeID
	MemberDigest  [32]byte
	HotEpoch      uint64
}

type BalloonConfig struct {
	TargetBytes  int64
	TargetWrites float64
	HardBytes    int64
	HardWrites   float64
	MaxPool      int // exhaustive candidate pool size; default 12
	MaxCopyBytes int64
}

// DesiredTopology is the cold target (V*, Host*). The balloon never executes it.
type DesiredTopology struct {
	Region       Prefix
	VNodes       []VNodeID
	Hosts        map[VNodeID]MachineID
	BaseDigest   [32]byte
	HotEpoch     uint64
	CopyBytes    int64
	MaxPressure  float64
	MachineCount int
}

func (d DesiredTopology) view() (*View, error) {
	return viewFromIDs(d.VNodes)
}

// PlanBalloon exhaustively evaluates small regional survivor/add combinations.
// It is intentionally slow and deterministic: balloons run only during stable
// periods and never sit on the foreground path. The view is not mutated.
func PlanBalloon(s BalloonSnapshot, cfg BalloonConfig) (DesiredTopology, error) {
	if s.View == nil {
		return DesiredTopology{}, fmt.Errorf("balloon needs a view")
	}
	current := activeIDs(s.View)
	pool := append([]VNodeID(nil), current...)
	seen := make(map[VNodeID]struct{}, len(pool))
	for _, v := range pool {
		seen[v] = struct{}{}
	}
	for _, v := range s.CandidateAdds {
		if _, ok := seen[v]; ok {
			continue
		}
		seen[v] = struct{}{}
		pool = append(pool, v)
	}
	sort.Slice(pool, func(i, j int) bool { return lessID(pool[i], pool[j]) })

	maxPool := cfg.MaxPool
	if maxPool <= 0 {
		maxPool = 12
	}
	if len(pool) > maxPool {
		return DesiredTopology{}, ErrRegionTooLarge
	}

	minSurvivors := requiredSurvivors(s.Zones, cfg)
	if minSurvivors > len(pool) {
		return DesiredTopology{}, ErrNoBetterConfiguration
	}

	currentEval, err := evaluateColdCandidate(s, current, cfg)
	if err != nil {
		return DesiredTopology{}, err
	}
	best := currentEval
	improved := false

	// Search from the theoretical lower bound upward. Stop after finding the
	// first vnode count with at least one valid candidate; fewer vnodes is the
	// primary cold objective, while copy/pressure break ties.
	for k := minSurvivors; k <= len(pool); k++ {
		foundAtK := false
		for _, keep := range combinations(pool, k) {
			candidate, err := evaluateColdCandidate(s, keep, cfg)
			if err != nil {
				continue
			}
			if cfg.MaxCopyBytes > 0 && candidate.CopyBytes > cfg.MaxCopyBytes {
				continue
			}
			foundAtK = true
			if betterCold(candidate, best) {
				best = candidate
				improved = true
			}
		}
		if foundAtK && len(best.VNodes) == k {
			break
		}
	}

	if !improved || sameVNodeSet(best.VNodes, current) && sameHosts(best.Hosts, s.Hosts, current) {
		return DesiredTopology{}, ErrNoBetterConfiguration
	}
	return best, nil
}

// CompileBalloonPlan turns a DesiredTopology into a TopologyPlan (ADD+REMOVE).
// Host placement and zone transfers live on TransitionPlan, not here.
func CompileBalloonPlan(current *View, desired DesiredTopology) (TopologyPlan, error) {
	if current == nil {
		return TopologyPlan{}, fmt.Errorf("nil view")
	}
	desiredSet := make(map[VNodeID]struct{}, len(desired.VNodes))
	var add []VNodeDescriptor
	for _, id := range desired.VNodes {
		desiredSet[id] = struct{}{}
		if current.HasID(id) {
			continue
		}
		name := EncodeName(id)
		if name == "" {
			name = id.String()
		}
		add = append(add, VNodeDescriptor{ID: id, Name: name})
	}
	var remove []string
	for _, d := range current.Active {
		if _, keep := desiredSet[d.ID]; !keep {
			remove = append(remove, d.Name)
		}
	}
	sort.Slice(add, func(i, j int) bool { return lessID(add[i].ID, add[j].ID) })
	sort.Strings(remove)
	digest := desired.BaseDigest
	if digest == [32]byte{} {
		digest = current.Digest
	}
	return TopologyPlan{
		BaseDigest: digest,
		Region:     desired.Region,
		Add:        add,
		Remove:     remove,
		Reason:     ReasonColdBalloon,
	}, nil
}

func requiredSurvivors(zones []ZoneStats, cfg BalloonConfig) int {
	var nbytes int64
	var writes float64
	for _, z := range zones {
		nbytes += z.Bytes
		writes += z.WriteFast
	}
	n := 1
	if cfg.TargetBytes > 0 {
		b := int((nbytes + cfg.TargetBytes - 1) / cfg.TargetBytes)
		if b > n {
			n = b
		}
	}
	if cfg.TargetWrites > 0 {
		w := int(math.Ceil(writes / cfg.TargetWrites))
		if w > n {
			n = w
		}
	}
	return n
}

type projectedVNodeLoad struct {
	VNode  VNodeID
	Bytes  int64
	Writes float64
}

func evaluateColdCandidate(s BalloonSnapshot, keep []VNodeID, cfg BalloonConfig) (DesiredTopology, error) {
	v, err := viewFromIDs(keep)
	if err != nil {
		return DesiredTopology{}, err
	}
	loads := make(map[VNodeID]*projectedVNodeLoad, len(keep))
	for _, id := range keep {
		loads[id] = &projectedVNodeLoad{VNode: id}
	}
	for _, z := range s.Zones {
		owner := v.Owner(z.ID())
		loads[owner].Bytes += z.Bytes
		loads[owner].Writes += z.WriteFast
	}

	hardBytes := cfg.HardBytes
	if hardBytes <= 0 {
		hardBytes = cfg.TargetBytes
	}
	hardWrites := cfg.HardWrites
	if hardWrites <= 0 {
		hardWrites = cfg.TargetWrites
	}
	for _, l := range loads {
		if hardBytes > 0 && l.Bytes > hardBytes {
			return DesiredTopology{}, fmt.Errorf("candidate overloads vnode bytes")
		}
		if hardWrites > 0 && l.Writes > hardWrites {
			return DesiredTopology{}, fmt.Errorf("candidate overloads vnode writes")
		}
	}

	hosts, maxPressure, err := placeProjectedLoads(loads, s.Offers)
	if err != nil {
		return DesiredTopology{}, err
	}

	copyBytes := int64(0)
	for _, z := range s.Zones {
		targetVNode := v.Owner(z.ID())
		target := AuthorityHolder{VNode: targetVNode, Machine: hosts[targetVNode]}
		if cur, ok := s.Authorities[z.Zone.Key()]; !ok || cur != target {
			copyBytes += z.Bytes
		}
	}

	machineSet := make(map[MachineID]struct{})
	for _, h := range hosts {
		machineSet[h] = struct{}{}
	}
	digest := s.MemberDigest
	if digest == [32]byte{} && s.View != nil {
		digest = s.View.Digest
	}
	return DesiredTopology{
		Region:       s.Region,
		VNodes:       append([]VNodeID(nil), keep...),
		Hosts:        hosts,
		BaseDigest:   digest,
		HotEpoch:     s.HotEpoch,
		CopyBytes:    copyBytes,
		MaxPressure:  maxPressure,
		MachineCount: len(machineSet),
	}, nil
}

func placeProjectedLoads(loads map[VNodeID]*projectedVNodeLoad, offers []ResourceOffer) (map[VNodeID]MachineID, float64, error) {
	if len(offers) == 0 {
		return nil, 0, ErrCapacity
	}
	virtual := append([]ResourceOffer(nil), offers...)
	work := make([]*projectedVNodeLoad, 0, len(loads))
	for _, l := range loads {
		cp := *l
		work = append(work, &cp)
	}
	sort.Slice(work, func(i, j int) bool {
		if work[i].Bytes != work[j].Bytes {
			return work[i].Bytes > work[j].Bytes
		}
		if work[i].Writes != work[j].Writes {
			return work[i].Writes > work[j].Writes
		}
		return lessID(work[i].VNode, work[j].VNode)
	})

	hosts := make(map[VNodeID]MachineID, len(work))
	maxP := 0.0
	for _, l := range work {
		best := -1
		bestP := 0.0
		for i := range virtual {
			o := &virtual[i]
			if o.AvailableDisk < l.Bytes {
				continue
			}
			if o.AvailableWrite > 0 && float64(o.AvailableWrite) < l.Writes {
				continue
			}
			room := o.AvailableDisk
			dp := float64(l.Bytes) / float64(room)
			wp := 0.0
			if o.AvailableWrite > 0 {
				wp = l.Writes / float64(o.AvailableWrite)
			}
			p := math.Max(dp, wp)
			if best < 0 || p < bestP || (p == bestP && o.MachineID < virtual[best].MachineID) {
				best, bestP = i, p
			}
		}
		if best < 0 {
			return nil, 0, ErrCapacity
		}
		hosts[l.VNode] = virtual[best].MachineID
		virtual[best].AvailableDisk -= l.Bytes
		if virtual[best].AvailableWrite > 0 {
			virtual[best].AvailableWrite -= int64(math.Ceil(l.Writes))
		}
		if bestP > maxP {
			maxP = bestP
		}
	}
	return hosts, maxP, nil
}

func betterCold(a, b DesiredTopology) bool {
	if len(a.VNodes) != len(b.VNodes) {
		return len(a.VNodes) < len(b.VNodes)
	}
	if a.MachineCount != b.MachineCount {
		return a.MachineCount < b.MachineCount
	}
	if a.CopyBytes != b.CopyBytes {
		return a.CopyBytes < b.CopyBytes
	}
	if a.MaxPressure != b.MaxPressure {
		return a.MaxPressure < b.MaxPressure
	}
	aa := append([]VNodeID(nil), a.VNodes...)
	bb := append([]VNodeID(nil), b.VNodes...)
	sort.Slice(aa, func(i, j int) bool { return lessID(aa[i], aa[j]) })
	sort.Slice(bb, func(i, j int) bool { return lessID(bb[i], bb[j]) })
	for i := range aa {
		if aa[i] != bb[i] {
			return lessID(aa[i], bb[i])
		}
	}
	return false
}

func combinations(ids []VNodeID, k int) [][]VNodeID {
	var out [][]VNodeID
	var cur []VNodeID
	var rec func(int)
	rec = func(start int) {
		if len(cur) == k {
			out = append(out, append([]VNodeID(nil), cur...))
			return
		}
		for i := start; i <= len(ids)-(k-len(cur)); i++ {
			cur = append(cur, ids[i])
			rec(i + 1)
			cur = cur[:len(cur)-1]
		}
	}
	rec(0)
	return out
}

func sameVNodeSet(a, b []VNodeID) bool {
	if len(a) != len(b) {
		return false
	}
	aa := append([]VNodeID(nil), a...)
	bb := append([]VNodeID(nil), b...)
	sort.Slice(aa, func(i, j int) bool { return lessID(aa[i], aa[j]) })
	sort.Slice(bb, func(i, j int) bool { return lessID(bb[i], bb[j]) })
	for i := range aa {
		if aa[i] != bb[i] {
			return false
		}
	}
	return true
}

func sameHosts(a, b map[VNodeID]MachineID, ids []VNodeID) bool {
	for _, id := range ids {
		if a[id] != b[id] {
			return false
		}
	}
	return true
}

func activeIDs(v *View) []VNodeID {
	if v == nil {
		return nil
	}
	out := make([]VNodeID, len(v.Active))
	for i, d := range v.Active {
		out[i] = d.ID
	}
	return out
}

func viewFromIDs(ids []VNodeID) (*View, error) {
	v := NewView(0)
	for _, id := range ids {
		name := EncodeName(id)
		if name == "" {
			name = id.String()
		}
		if err := v.Add(name, id); err != nil {
			return nil, err
		}
	}
	return v, nil
}

func lessID(a, b ID) bool {
	return bytes.Compare(a[:], b[:]) < 0
}
