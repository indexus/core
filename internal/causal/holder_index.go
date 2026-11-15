package causal

import (
	"sync/atomic"

	"github.com/indexus/go-indexus-core/internal/tree"
)

// holderIndex answers holderOf without walking the proof graph again. Walking
// it costs a JSON encoding and a SHA-256 of the genesis and of each certificate
// on the path, and an inventory scan asks once per zone: 125 000 zones made the
// idle monitoring count of a node cost about 10 % of a core.
//
// It is a pure function of one Authority value. A replica publishes a new
// Authority on every merge (copy on write), so an index is valid exactly while
// it was built from the replica's current authority pointer.
type holderIndex struct {
	authority *Authority
	leaves    []indexedLeaf
}

// indexedLeaf is one terminal token, with the region in which Leaves reaches
// it: its grant intersected with every ancestor grant on the way down.
type indexedLeaf struct {
	reach tree.Region
	token Token
	grant Grant
}

func newHolderIndex(a *Authority) (*holderIndex, error) {
	index := &holderIndex{authority: a}
	genesis := a.genesis
	var visit func(Token, tree.Region) error
	visit = func(token Token, above tree.Region) error {
		grant, err := a.Grant(token)
		if err != nil {
			return err
		}
		reach, ok := grant.Region.Intersect(above)
		if !ok {
			return nil
		}
		digest, ok := a.next[token]
		if !ok {
			index.leaves = append(index.leaves, indexedLeaf{reach: reach, token: token, grant: grant})
			return nil
		}
		for i := range a.Certificates[digest].Outputs {
			if err := visit(Token{digest, i}, reach); err != nil {
				return err
			}
		}
		return nil
	}
	if err := visit(genesis, tree.Region{}); err != nil {
		return nil, err
	}
	return index, nil
}

// holderOf is Authority.holderOf with the leaves read from the index.
func (x *holderIndex) holderOf(id tree.ID, collection, location string) (Holder, Token, error) {
	var found *indexedLeaf
	for i := range x.leaves {
		if !x.leaves[i].reach.Contains(id) {
			continue
		}
		if found != nil {
			return Holder{}, Token{}, ErrConflict
		}
		found = &x.leaves[i]
	}
	if found == nil {
		return Holder{}, Token{}, ErrConflict
	}
	grant := found.grant
	for _, digest := range x.authority.byZone[id] {
		z := x.authority.ZoneTransfers[digest]
		if collection != "" && (z.Zone.Collection != collection || z.Zone.Location != location) {
			continue
		}
		if z.From.VNode == grant.Holder.VNode && z.From.Storage == grant.Holder.Storage && !x.authority.closed[z.Operation] {
			return z.To, found.token, nil
		}
	}
	return grant.Holder, found.token, nil
}

// holderIndexCache keeps the index of the latest authority a replica served.
type holderIndexCache struct {
	current atomic.Pointer[holderIndex]
}

// of returns the index of a, building it when a is not the cached authority.
// The caller holds the replica's read lock, so a does not change meanwhile.
func (c *holderIndexCache) of(a *Authority) (*holderIndex, error) {
	if index := c.current.Load(); index != nil && index.authority == a {
		return index, nil
	}
	index, err := newHolderIndex(a)
	if err != nil {
		return nil, err
	}
	c.current.Store(index)
	return index, nil
}
