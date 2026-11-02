package protocol

import (
	"fmt"
	"sort"
)

type DAGNode struct {
	Move     *Move
	Children []*DAGNode
	Parent   *DAGNode
}

type DAG struct {
	nodes map[Key]*DAGNode
}

func BuildDAG(moves []*Move) *DAG {
	d := &DAG{nodes: make(map[Key]*DAGNode, len(moves))}
	for _, m := range moves {
		if m == nil {
			continue
		}
		d.nodes[m.Zone.Key()] = &DAGNode{Move: m}
	}
	for _, n := range d.nodes {
		// Link the nearest affected ancestor. Walking the bounded path avoids
		// a quadratic all-pairs scan and preserves coincident XOR addresses.
		key := n.Move.Zone.Key()
		for location := BASE64.Parent(key.Location); location != ""; location = BASE64.Parent(location) {
			if parent := d.nodes[Key{Collection: key.Collection, Location: location}]; parent != nil {
				n.Parent = parent
				parent.Children = append(parent.Children, n)
				break
			}
		}
	}
	return d
}

func (n *DAGNode) descendantsPrepared() bool {
	if n == nil {
		return true
	}
	for _, ch := range n.Children {
		if !ch.Move.Prepared() || !ch.descendantsPrepared() {
			return false
		}
	}
	return true
}

// ReadyToStart returns moves whose changed descendants are PREPARED
// (mirror converged). It does not require CUTOVER_READY. Independent
// leaves may start together.
func (d *DAG) ReadyToStart() []*Move {
	if d == nil {
		return nil
	}
	var out []*Move
	for _, n := range d.nodes {
		if n.Move.Ready() || n.Move.State == Aborted || n.Move.State >= Frozen {
			continue
		}
		if n.Move.State > Planned && n.Move.State < Ready {
			continue
		}
		if n.descendantsPrepared() {
			out = append(out, n.Move)
		}
	}
	return out
}

// FreezeLevels returns bottom-up waves for the final barrier.
func (d *DAG) FreezeLevels() [][]*Move {
	if d == nil {
		return nil
	}
	remaining := make(map[Key]*DAGNode, len(d.nodes))
	for id, n := range d.nodes {
		remaining[id] = n
	}
	var levels [][]*Move
	for len(remaining) > 0 {
		var leaf []*Move
		for _, n := range remaining {
			blocked := false
			for _, ch := range n.Children {
				if _, ok := remaining[ch.Move.Zone.Key()]; ok {
					blocked = true
					break
				}
			}
			if !blocked {
				leaf = append(leaf, n.Move)
			}
		}
		if len(leaf) == 0 {
			for _, n := range remaining {
				leaf = append(leaf, n.Move)
			}
			levels = append(levels, leaf)
			break
		}
		// Select the entire wave before removing it: deleting children while
		// scanning would let their parent enter the same wave in map order.
		sort.Slice(leaf, func(i, j int) bool {
			a, b := leaf[i].Zone, leaf[j].Zone
			if a.Collection != b.Collection {
				return a.Collection < b.Collection
			}
			return a.Location < b.Location
		})
		for _, move := range leaf {
			delete(remaining, move.Zone.Key())
		}
		levels = append(levels, leaf)
	}
	return levels
}

type ComponentID string

// ActivationComponent is one membership mutation: many zone Moves, one CAS.
type ActivationComponent struct {
	ID              ComponentID
	OldView         *View
	NewView         *View
	Delta           Delta
	Moves           map[Key]*Move
	State           State
	IntentPersisted bool
}

func NewComponent(id ComponentID, old *View, delta Delta) (*ActivationComponent, error) {
	next, err := Apply(old, delta)
	if err != nil {
		return nil, err
	}
	return &ActivationComponent{
		ID:      id,
		OldView: old,
		NewView: next,
		Delta:   delta,
		Moves:   make(map[Key]*Move),
	}, nil
}

func (c *ActivationComponent) TargetOwner(zone ID) VNodeID {
	if c == nil || c.NewView == nil {
		return Zero
	}
	return c.NewView.Owner(zone)
}

func (c *ActivationComponent) EnsureMove(z ZoneKey, donor, receiver string) *Move {
	if c.Moves == nil {
		c.Moves = make(map[Key]*Move)
	}
	if m, ok := c.Moves[z.Key()]; ok {
		return m
	}
	m := NewMove(z, donor, receiver)
	c.Moves[z.Key()] = m
	return m
}

func (c *ActivationComponent) Reconcile(zones []ZoneKey) {
	if c == nil || c.OldView == nil || c.NewView == nil {
		return
	}
	for _, z := range zones {
		old := c.OldView.Owner(z.ID)
		neu := c.NewView.Owner(z.ID)
		if old == neu {
			continue
		}
		c.EnsureMove(z, c.OldView.NameOf(old), c.NewView.NameOf(neu))
	}
}

func (c *ActivationComponent) OnMaterialize(parent, child ZoneKey) {
	if c == nil {
		return
	}
	if m, ok := c.Moves[parent.Key()]; ok && m.Pipeline != nil {
		if err := m.Pipeline.AllowMaterialize(); err != nil {
			return
		}
	}
	old := c.OldView.Owner(child.ID)
	neu := c.NewView.Owner(child.ID)
	if old == neu {
		return
	}
	c.EnsureMove(child, c.OldView.NameOf(old), c.NewView.NameOf(neu))
	if m, ok := c.Moves[parent.Key()]; ok && m.Ready() {
		m.State = Mirroring
		if m.Pipeline != nil {
			m.Pipeline.Phase = HandoffMirror
		}
	}
}

func (c *ActivationComponent) DAG() *DAG {
	moves := make([]*Move, 0, len(c.Moves))
	for _, m := range c.Moves {
		moves = append(moves, m)
	}
	return BuildDAG(moves)
}

func (c *ActivationComponent) CanCommit() error {
	if c == nil {
		return fmt.Errorf("nil component")
	}
	ready := make(map[Key]bool, len(c.Moves))
	zones := make([]Key, 0, len(c.Moves))
	keys := make([]ZoneKey, 0, len(c.Moves))
	for _, m := range c.Moves {
		k := Key{Collection: m.Zone.Collection, Location: m.Zone.Location}
		zones = append(zones, k)
		keys = append(keys, m.Zone)
		ready[k] = m.Ready()
	}
	if stolen := c.StolenIfActivated(keys); len(stolen) > 0 {
		return fmt.Errorf("zone %s/%s not READY", stolen[0].Collection, stolen[0].Location)
	}
	act := &Activation{IntentID: string(c.ID), Generation: 1, Zones: zones}
	if c.NewView != nil {
		act.Generation = c.NewView.Generation
		for _, d := range c.Delta.Add {
			act.NewNames = append(act.NewNames, d.Name)
		}
	}
	return act.CanCommit(ready)
}

func (c *ActivationComponent) ZoneIsReady(z ZoneKey) bool {
	if c == nil {
		return false
	}
	m, ok := c.Moves[z.Key()]
	return ok && m.Ready()
}

func (c *ActivationComponent) EmptyDelta() bool {
	return c == nil || c.Delta.Empty()
}

// BuildActivationComponents partitions new vnodes so each CAS is independent.
//
// Two added vnodes share a component when activating one without the other
// would assign a zone to an owner that is not owner(z) in the full new view.
// Independent leaves (J1 vs J3) become separate components and may commit as
// soon as their own Moves are READY — the controller does not wait to peel
// the whole subtree. Geometrically nested IDs (J1 then J2) share one CAS.
func BuildActivationComponents(old, neu *View, zones []ZoneKey) ([]*ActivationComponent, error) {
	if old == nil || neu == nil {
		return nil, fmt.Errorf("nil view")
	}
	added := neu.AddedSince(old)
	if len(added) == 0 {
		c, err := NewComponent("residual", old, Delta{BaseDigest: old.Digest})
		if err != nil {
			return nil, err
		}
		c.Reconcile(zones)
		return []*ActivationComponent{c}, nil
	}
	parent := make([]int, len(added))
	for i := range parent {
		parent[i] = i
	}
	var find func(int) int
	find = func(i int) int {
		if parent[i] != i {
			parent[i] = find(parent[i])
		}
		return parent[i]
	}
	union := func(a, b int) {
		pa, pb := find(a), find(b)
		if pa != pb {
			parent[pb] = pa
		}
	}
	index := make(map[VNodeID]int, len(added))
	for i, d := range added {
		index[d.ID] = i
	}
	zoneIDs := make([]ID, len(zones))
	for i, z := range zones {
		zoneIDs[i] = z.ID
	}
	for i := 0; i < len(added); i++ {
		for j := i + 1; j < len(added); j++ {
			if interferesAdd(old, neu, added[i], added[j], zoneIDs) || interferesAdd(old, neu, added[j], added[i], zoneIDs) {
				union(i, j)
			}
		}
	}
	repairCoupling(old, neu, added, index, zoneIDs, find, union)
	groups := map[int][]VNodeDescriptor{}
	for i, d := range added {
		r := find(i)
		groups[r] = append(groups[r], d)
	}
	type keyed struct {
		id   string
		desc []VNodeDescriptor
	}
	var list []keyed
	for _, desc := range groups {
		sort.Slice(desc, func(a, b int) bool { return desc[a].Name < desc[b].Name })
		id := desc[0].Name
		for i := 1; i < len(desc); i++ {
			id += "+" + desc[i].Name
		}
		list = append(list, keyed{id: id, desc: desc})
	}
	sort.Slice(list, func(i, j int) bool { return list[i].id < list[j].id })
	out := make([]*ActivationComponent, 0, len(list))
	for _, g := range list {
		c, err := NewComponent(ComponentID(g.id), old, Delta{
			BaseDigest: old.Digest,
			Add:        g.desc,
		})
		if err != nil {
			return nil, err
		}
		c.Reconcile(zones)
		out = append(out, c)
	}
	return out, nil
}

// interferesAdd is true when Ja alone already stole a zone, but not to the
// full-new owner, and adding Jb corrects that zone. Independent leaves that
// only steal their own zones do not interfere.
func interferesAdd(old, full *View, ja, jb VNodeDescriptor, zones []ID) bool {
	va, err := Extend(old, ja)
	if err != nil {
		return true
	}
	vab, err := Extend(old, ja, jb)
	if err != nil {
		return true
	}
	for _, z := range zones {
		oOld := old.Owner(z)
		oA := va.Owner(z)
		oAB := vab.Owner(z)
		oFull := full.Owner(z)
		if oA != oOld && oA != oFull && oAB == oFull {
			return true
		}
	}
	return false
}

func repairCoupling(old, neu *View, added []VNodeDescriptor, index map[VNodeID]int, zones []ID, find func(int) int, union func(int, int)) {
	for {
		merged := false
		groups := map[int][]int{}
		for i := range added {
			groups[find(i)] = append(groups[find(i)], i)
		}
		for root, idxs := range groups {
			desc := make([]VNodeDescriptor, len(idxs))
			for k, i := range idxs {
				desc[k] = added[i]
			}
			vs, err := Extend(old, desc...)
			if err != nil {
				continue
			}
			for _, z := range zones {
				oS := vs.Owner(z)
				if oS == old.Owner(z) || oS == neu.Owner(z) {
					continue
				}
				for _, id := range []VNodeID{neu.Owner(z), oS} {
					j, ok := index[id]
					if !ok {
						continue
					}
					if find(j) != find(root) {
						union(root, j)
						merged = true
					}
				}
			}
		}
		if !merged {
			return
		}
	}
}

// StolenIfActivated lists zones whose owner would change under proposed
// without a READY move. Activating in that state violates XOR (D8).
func StolenIfActivated(old, proposed *View, moves map[Key]*Move, zones []ZoneKey) []ZoneKey {
	var stolen []ZoneKey
	if old == nil || proposed == nil {
		return stolen
	}
	for _, z := range zones {
		if old.Owner(z.ID) == proposed.Owner(z.ID) {
			continue
		}
		m, ok := moves[z.Key()]
		if !ok || !m.Ready() {
			stolen = append(stolen, z)
		}
	}
	return stolen
}

func (c *ActivationComponent) StolenIfActivated(zones []ZoneKey) []ZoneKey {
	if c == nil {
		return nil
	}
	return StolenIfActivated(c.OldView, c.NewView, c.Moves, zones)
}
