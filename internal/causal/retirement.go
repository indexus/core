package causal

import (
	"maps"
	"slices"

	"github.com/indexus/go-indexus-core/internal/tree"
)

// RetirementRecord is an immutable causal operation. Its proof consists of
// outputs of this holder's own outgoing certificates, never a routing opinion.
// The durable publisher separately verifies installation ACKs and seals intake.
// Retirement dots share the activation frontier, preserving historical views.
type RetirementRecord struct {
	VNode        tree.VNodeDescriptor
	From         Holder
	Op           Dot
	Dependencies Frontier
	Proof        []Token
}

func (r RetirementRecord) Digest() Digest { return Hash(r) }
func cloneRetirement(r RetirementRecord) RetirementRecord {
	r.Dependencies = maps.Clone(r.Dependencies)
	r.Proof = slices.Clone(r.Proof)
	return r
}
func (t *TopologyReplica) IsRetired(name string) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.retiredIn(t.ready, name)
}
func (t *TopologyReplica) retiredIn(ready map[Dot]bool, name string) bool {
	for dot, r := range t.retirements {
		if ready[dot] && r.VNode.Name == name {
			return true
		}
	}
	return false
}
func (t *TopologyReplica) retirementReady(r RetirementRecord) error {
	view, err := t.dependencyView(r.Dependencies)
	if err != nil {
		return err
	}
	id, ok := view.IDOf(r.VNode.Name)
	if !ok || id != r.VNode.ID {
		return ErrConflict
	}
	from, _, err := t.placement(r.VNode.Name)
	if err != nil {
		return err
	}
	if from != r.From {
		return ErrDependency
	}
	cell, err := tree.Cell(view, r.VNode.Name)
	if err != nil {
		return err
	}
	var regions []tree.Region
	for _, token := range r.Proof {
		c, ok := t.authority.Certificates[token.Certificate]
		if !ok {
			return ErrDependency
		}
		if c.From != r.From || token.Index < 0 || token.Index >= len(c.Outputs) {
			return ErrConflict
		}
		grant := c.Outputs[token.Index]
		if grant.Holder.VNode == r.VNode.Name {
			return ErrConflict
		}
		regions = append(regions, grant.Region)
	}
	if !tree.CoversRegions(cell, regions) {
		return ErrConflict
	}
	leaves, err := t.authority.Leaves(tree.Region{})
	if err != nil {
		return err
	}
	for _, token := range leaves {
		grant, err := t.authority.Grant(token)
		if err != nil {
			return err
		}
		if grant.Holder.VNode == r.VNode.Name {
			return ErrDependency
		}
	}
	// Completed regional certificates supersede their provisional zone flips.
	for _, z := range t.authority.ZoneTransfers {
		holder, _, err := t.authority.HolderOfZone(z.Zone)
		if err != nil {
			return err
		}
		if holder.VNode == r.VNode.Name {
			return ErrDependency
		}
	}
	return nil
}
