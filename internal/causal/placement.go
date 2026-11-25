package causal

import (
	"github.com/indexus/go-indexus-core/internal/tree"

	"maps"
	"slices"
)

// PlacementRecord moves a physical host, never a vnode identifier. Its chain is
// independent of the grow-only logical topology and has a unique successor.
type PlacementRecord struct {
	VNode        string
	Operation    string
	Previous     Digest
	From, To     Holder
	Dependencies Frontier
	Proof        []Token
}

func (p PlacementRecord) Digest() Digest { return Hash(p) }
func placementOrigin(holder Holder) Digest {
	return Hash(struct {
		Kind   string
		Holder Holder
	}{"placement-origin", holder})
}
func (t *TopologyReplica) initialPlacement(name string) (Holder, error) {
	if name == t.root.Name {
		return t.authority.Genesis.Holder, nil
	}
	for dot := range t.ready {
		record := t.records[dot]
		if record.VNode.Name == name {
			return record.Holder, nil
		}
	}
	return Holder{}, ErrDependency
}
func (t *TopologyReplica) placement(name string) (Holder, Digest, error) {
	holder, err := t.initialPlacement(name)
	if err != nil {
		return Holder{}, Digest{}, err
	}
	tip := placementOrigin(holder)
	for {
		advanced := false
		for _, move := range t.moves {
			if move.VNode == name && move.Previous == tip {
				holder, tip, advanced = move.To, move.Digest(), true
				break
			}
		}
		if !advanced {
			return holder, tip, nil
		}
	}
}
func (t *TopologyReplica) Placement(name string) (Holder, Digest, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.cachedPlacement(name)
}

// ForwardPlacement advances a known old physical endpoint in O(1). A future
// endpoint outside the accepted MOVE chain is kept as-is. Callers must bind
// newly authored returns to their placement stamp before forwarding an older
// endpoint. This changes a route, not any write right.
func (t *TopologyReplica) ForwardPlacement(holder Holder) Holder {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if next, ok := t.forwarding[holder]; ok {
		return next
	}
	return holder
}

func (t *TopologyReplica) addPlacement(move PlacementRecord) error {
	if move.Operation == "" || move.VNode != move.From.VNode || move.VNode != move.To.VNode || !move.To.Valid() || move.From == move.To {
		return ErrConflict
	}
	holder, tip, err := t.placement(move.VNode)
	if err != nil {
		return err
	}
	if _, ok := t.moves[move.Digest()]; ok {
		return nil
	}
	if tip != move.Previous {
		for _, old := range t.moves {
			if old.Previous == move.Previous && old.VNode == move.VNode {
				return ErrConflict
			}
		}
		return ErrDependency
	}
	if holder != move.From {
		return ErrConflict
	}
	view, err := t.dependencyView(move.Dependencies)
	if err != nil {
		return err
	}
	cell, err := tree.Cell(view, move.VNode)
	if err != nil {
		return ErrDependency
	}
	var regions []tree.Region
	for _, token := range move.Proof {
		grant, err := t.authority.Grant(token)
		if err != nil {
			return err
		}
		if grant.Holder != move.To {
			return ErrConflict
		}
		regions = append(regions, grant.Region)
	}
	if !tree.CoversRegions(cell, regions) {
		return ErrConflict
	}
	move.Dependencies = maps.Clone(move.Dependencies)
	move.Proof = slices.Clone(move.Proof)
	t.moves[move.Digest()] = move
	return nil
}
