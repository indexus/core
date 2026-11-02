package cluster

import (
	"fmt"
	"github.com/indexus/go-indexus-core/internal/protocol"
	"maps"
	"slices"
	"sort"
)

func (s *State) apply(c Command) error {
	if c.Cluster == "" {
		return ErrWrongCluster
	}
	if c.Kind == "init" {
		if c.Initial == nil || c.Initial.Endpoint == "" {
			return fmt.Errorf("initial member required")
		}
		if s.Cluster != "" {
			m, ok := s.Members[c.Initial.VNode.Name]
			if s.Cluster == c.Cluster && ok && m == *c.Initial {
				return nil
			}
			return ErrConflict
		}
		v := protocol.NewView(1)
		if err := v.Add(c.Initial.VNode.Name, c.Initial.VNode.ID); err != nil {
			return err
		}
		s.Cluster = c.Cluster
		s.Topology = encodeView(v)
		s.Members = map[string]Member{c.Initial.VNode.Name: *c.Initial}
		s.Transactions = map[string]*Transaction{}
		return nil
	}
	if c.Cluster != s.Cluster {
		return ErrWrongCluster
	}
	if c.ID == "" {
		return fmt.Errorf("operation identity required")
	}
	switch c.Kind {
	case "bind":
		if c.StorageID == "" {
			return ErrConflict
		}
		if s.StorageIDs == nil {
			s.StorageIDs = map[string]string{}
		}
		if old := s.StorageIDs[c.ID]; old != "" && old != c.StorageID {
			return ErrMissingData
		}
		s.StorageIDs[c.ID] = c.StorageID
		return nil
	case "propose":
		if s.Proposal != nil {
			if s.Proposal.ID == c.ID && digest(s.Proposal.Plan) == digest(c.Plan) {
				return nil
			}
			return ErrConflict
		}
		if s.Pending != "" || c.Plan.BaseDigest != s.Topology.Digest || len(c.Plan.Add) == 0 {
			return ErrConflict
		}
		if s.Transactions[c.ID] != nil {
			return ErrConflict
		}
		view, err := s.Topology.View()
		if err != nil {
			return err
		}
		if _, err := protocol.ValidatePlan(view, c.Plan, nil); err != nil {
			return err
		}
		s.Proposal = &Proposal{ID: c.ID, Plan: c.Plan, Members: map[string]Member{}}
		return nil
	case "register":
		p := s.Proposal
		if p == nil || p.ID != c.ID || len(c.Members) != 1 {
			return ErrConflict
		}
		m := c.Members[0]
		found := false
		for _, vnode := range p.Plan.Add {
			if vnode == m.VNode {
				found = true
			}
		}
		if !found || m.Endpoint == "" {
			return ErrConflict
		}
		if old, ok := p.Members[m.VNode.Name]; ok && old != m {
			return ErrConflict
		}
		if old, ok := s.Members[m.VNode.Name]; ok && old != m {
			return ErrConflict
		}
		p.Members[m.VNode.Name] = m
		if len(p.Members) < len(p.Plan.Add) {
			return nil
		}
		members := make([]Member, 0, len(p.Plan.Add))
		for _, vnode := range p.Plan.Add {
			members = append(members, p.Members[vnode.Name])
		}
		if err := s.begin(Command{ID: p.ID, Plan: p.Plan, Members: members}); err != nil {
			return err
		}
		s.Proposal = nil
		return nil
	case "abort":
		if s.Proposal != nil && s.Proposal.ID == c.ID {
			p := s.Proposal
			s.Transactions[c.ID] = &Transaction{ID: c.ID, Plan: p.Plan, Base: s.Topology, Status: "aborted"}
			s.Proposal = nil
			return nil
		}
	}
	if c.Kind == "begin" {
		return s.begin(c)
	}
	tx := s.Transactions[c.ID]
	if tx == nil {
		return ErrConflict
	}
	switch c.Kind {
	case "receipts":
		// Validate the complete batch before publishing any receipt from it.
		draft := *s
		draft.Transactions = maps.Clone(s.Transactions)
		copy := *tx
		copy.Receipts = maps.Clone(tx.Receipts)
		draft.Transactions[c.ID] = &copy
		for _, receipt := range c.Receipts {
			if err := draft.apply(Command{Cluster: c.Cluster, Kind: "receipt", ID: c.ID, Receipt: &receipt}); err != nil {
				return err
			}
		}
		tx.Receipts = copy.Receipts
		return nil
	case "fence":
		if c.Fence == nil {
			return fmt.Errorf("fence required")
		}
		if tx.Status != "preparing" {
			return ErrConflict
		}
		f := *c.Fence
		base, err := tx.Base.View()
		if err != nil {
			return err
		}
		if f.BaseDigest != tx.Base.Digest || !base.HasName(f.Node) {
			return ErrConflict
		}
		seen := map[string]bool{}
		for _, z := range f.Zones {
			if err := canonicalSeal(z); err != nil {
				return err
			}
			key := sealKey(z.Zone)
			if seen[key] || base.NameOf(base.Owner(z.Zone.ID)) != f.Node {
				return ErrConflict
			}
			seen[key] = true
		}
		sort.Slice(f.Zones, func(i, j int) bool { return sealKey(f.Zones[i].Zone) < sealKey(f.Zones[j].Zone) })
		if old, ok := tx.Fences[f.Node]; ok && digest(old) != digest(f) {
			return ErrConflict
		}
		tx.Fences[f.Node] = f
		return nil
	case "receipt":
		if c.Receipt == nil {
			return fmt.Errorf("receipt required")
		}
		if tx.Status != "preparing" {
			return ErrConflict
		}
		r := *c.Receipt
		if err := canonicalSeal(r.Seal); err != nil {
			return err
		}
		f, ok := tx.Fences[r.Source]
		if !ok {
			return ErrNotReady
		}
		matched := false
		for _, z := range f.Zones {
			if z == r.Seal {
				matched = true
				break
			}
		}
		if !matched {
			return ErrConflict
		}
		base, err := tx.Base.View()
		if err != nil {
			return err
		}
		next, err := protocol.Apply(base, tx.Plan.Delta())
		if err != nil {
			return err
		}
		if next.NameOf(next.Owner(r.Seal.Zone.ID)) != r.Target {
			return ErrConflict
		}
		key := sealKey(r.Seal.Zone)
		if old, ok := tx.Receipts[key]; ok && old != r {
			return ErrConflict
		}
		tx.Receipts[key] = r
		return nil
	case "abort":
		if tx.Status == "committed" {
			return ErrConflict
		}
		tx.Status = "aborted"
		if s.Pending == tx.ID {
			s.Pending = ""
		}
		return nil
	case "commit":
		if tx.Status == "committed" {
			return nil
		}
		if tx.Status != "preparing" || s.Pending != tx.ID {
			return ErrConflict
		}
		return s.commit(tx)
	default:
		return fmt.Errorf("unknown cluster command %q", c.Kind)
	}
}
func (s *State) begin(c Command) error {
	// Only the proposal, not mutable acknowledgements, defines replay identity.
	fingerprint := digest(struct {
		Plan    protocol.TopologyPlan
		Members []Member
	}{c.Plan, c.Members})
	if old := s.Transactions[c.ID]; old != nil {
		if old.RequestDigest == fingerprint {
			return nil
		}
		return ErrConflict
	}
	if (s.Proposal != nil && (s.Proposal.ID != c.ID || digest(s.Proposal.Plan) != digest(c.Plan))) || s.Pending != "" || c.Plan.BaseDigest != s.Topology.Digest {
		return ErrConflict
	}
	current, err := s.Topology.View()
	if err != nil {
		return err
	}
	if _, err = protocol.ValidatePlan(current, c.Plan, nil); err != nil {
		return err
	}
	members := make(map[string]Member, len(c.Members))
	for _, m := range c.Members {
		if m.Endpoint == "" || members[m.VNode.Name].Endpoint != "" {
			return ErrConflict
		}
		if old, ok := s.Members[m.VNode.Name]; ok && old != m {
			return ErrConflict
		}
		members[m.VNode.Name] = m
	}
	for _, d := range c.Plan.Add {
		if m, ok := members[d.Name]; !ok || m.VNode != d {
			return ErrConflict
		}
	}
	for name, m := range members {
		s.Members[name] = m
	}
	s.Transactions[c.ID] = &Transaction{ID: c.ID, Plan: c.Plan, RequestDigest: fingerprint, Base: s.Topology, Fences: map[string]Fence{}, Receipts: map[string]Receipt{}, Status: "preparing"}
	s.Pending = c.ID
	return nil
}
func (s *State) commit(tx *Transaction) error {
	base, err := tx.Base.View()
	if err != nil {
		return err
	}
	if s.Topology.Digest != base.Digest {
		return ErrConflict
	}
	var zones []protocol.ZoneStats
	for _, owner := range base.Active {
		f, ok := tx.Fences[owner.Name]
		if !ok {
			return ErrNotReady
		}
		for _, z := range f.Zones {
			zones = append(zones, protocol.ZoneStats{Zone: z.Zone, Items: z.Items, Bytes: z.Bytes})
		}
	}
	vp, err := protocol.ValidatePlan(base, tx.Plan, zones)
	if err != nil {
		return err
	}
	for _, ch := range vp.Changes {
		r, ok := tx.Receipts[sealKey(ch.Zone)]
		if !ok || r.Source != base.NameOf(ch.OldOwner) || r.Target != vp.Next.NameOf(ch.NewOwner) {
			return ErrNotReady
		}
	}
	store := protocol.NewTopologyStore(base)
	next, err := store.CAS(base.Digest, tx.Plan.Delta())
	if err != nil {
		return err
	}
	s.Topology = encodeView(next)
	tx.Result = s.Topology
	tx.Status = "committed"
	s.Pending = ""
	return nil
}

// clone isolates every mutable container before returning quorum state. Raft
// snapshots still use JSON; ordinary reads do not serialize historical fences.
func (s *State) clone() *State {
	out := *s
	out.StorageIDs = maps.Clone(s.StorageIDs)
	out.Members = maps.Clone(s.Members)
	out.Topology.Active = slices.Clone(s.Topology.Active)
	clonePlan := func(p protocol.TopologyPlan) protocol.TopologyPlan {
		p.Add = slices.Clone(p.Add)
		p.Remove = slices.Clone(p.Remove)
		p.Changes = slices.Clone(p.Changes)
		return p
	}
	if s.Proposal != nil {
		p := *s.Proposal
		p.Plan = clonePlan(p.Plan)
		p.Members = maps.Clone(p.Members)
		out.Proposal = &p
	}
	out.Transactions = make(map[string]*Transaction, len(s.Transactions))
	for id, tx := range s.Transactions {
		copy := *tx
		copy.Plan = clonePlan(tx.Plan)
		copy.Base.Active = slices.Clone(tx.Base.Active)
		copy.Result.Active = slices.Clone(tx.Result.Active)
		copy.Receipts = maps.Clone(tx.Receipts)
		copy.Fences = maps.Clone(tx.Fences)
		for node, fence := range copy.Fences {
			fence.Zones = slices.Clone(fence.Zones)
			copy.Fences[node] = fence
		}
		out.Transactions[id] = &copy
	}
	return &out
}

func (s *State) validateSnapshot() error {
	view, err := s.Topology.View()
	if err != nil {
		return err
	}
	if s.Members == nil || s.Transactions == nil {
		return fmt.Errorf("incomplete metadata snapshot")
	}
	for _, vnode := range view.Active {
		if member, ok := s.Members[vnode.Name]; !ok || member.VNode != vnode || member.Endpoint == "" {
			return ErrConflict
		}
	}
	preparing := 0
	for id, tx := range s.Transactions {
		if tx == nil || tx.ID != id {
			return ErrConflict
		}
		base, err := tx.Base.View()
		if err != nil {
			return err
		}
		if tx.Plan.BaseDigest != base.Digest {
			return ErrConflict
		}
		switch tx.Status {
		case "preparing":
			preparing++
			if s.Pending != id || base.Digest != view.Digest || tx.Fences == nil || tx.Receipts == nil {
				return ErrConflict
			}
		case "committed":
			next, err := protocol.Apply(base, tx.Plan.Delta())
			if err != nil {
				return err
			}
			if next.Digest != tx.Result.Digest || next.Generation != tx.Result.Generation || next.Generation > view.Generation {
				return ErrConflict
			}
		case "aborted":
		default:
			return ErrConflict
		}
		for name, f := range tx.Fences {
			if name != f.Node || !base.HasName(name) || f.BaseDigest != base.Digest {
				return ErrConflict
			}
			for _, seal := range f.Zones {
				if err := canonicalSeal(seal); err != nil {
					return err
				}
				if base.NameOf(base.Owner(seal.Zone.ID)) != name {
					return ErrConflict
				}
			}
		}
	}
	if (s.Pending == "" && preparing != 0) || (s.Pending != "" && preparing != 1) {
		return ErrConflict
	}
	if p := s.Proposal; p != nil {
		if s.Pending != "" || p.ID == "" || p.Members == nil || s.Transactions[p.ID] != nil {
			return ErrConflict
		}
		if _, err := protocol.ValidatePlan(view, p.Plan, nil); err != nil {
			return err
		}
		for name, member := range p.Members {
			found := false
			for _, vnode := range p.Plan.Add {
				if vnode.Name == name && member.VNode == vnode && member.Endpoint != "" {
					found = true
				}
			}
			if !found {
				return ErrConflict
			}
		}
	}
	return nil
}

type Member struct {
	VNode    protocol.VNodeDescriptor
	Endpoint string
}

type Fence struct {
	Node       string
	BaseDigest [32]byte
	Zones      []ZoneSeal
}

type Transaction struct {
	ID            string
	Plan          protocol.TopologyPlan
	RequestDigest [32]byte
	Base          Topology
	Fences        map[string]Fence
	Receipts      map[string]Receipt
	Status        string // preparing, committed, aborted
	Result        Topology
}

type Proposal struct {
	ID      string
	Plan    protocol.TopologyPlan
	Members map[string]Member
}

type State struct {
	StorageIDs   map[string]string
	Proposal     *Proposal
	Cluster      string
	Topology     Topology
	Members      map[string]Member
	Pending      string
	Transactions map[string]*Transaction
}

type Command struct {
	Receipts  []Receipt
	StorageID string
	Cluster   string
	Kind      string
	ID        string
	Initial   *Member
	Plan      protocol.TopologyPlan
	Members   []Member
	Fence     *Fence
	Receipt   *Receipt
}
