package storage

import (
	"context"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/tree"
)

// CausalInventoryPrefix has the same completeness contract as CausalInventory,
// but excludes unrelated canonical zone keys before decoding their records.
// The geometric ID is insufficient here: ancestors and descendants may share it.
func (s *Store) CausalInventoryPrefix(collection, prefix string) ([]Snapshot, error) {
	zone, err := tree.NewZoneKey(collection, prefix)
	if err != nil {
		return nil, err
	}
	return s.causalInventory(&zone)
}

func (s *Store) causalInventory(query *tree.ZoneKey) ([]Snapshot, error) {
	return read(s, func(tx *Tx) ([]Snapshot, error) {
		if _, err := s.completeInventorySnapshot(context.Background(), tx, inventoryQueryRegion(query)); err != nil {
			return nil, err
		}
		return s.inventoryScan(context.Background(), tx, false, query, 0, nil)
	})
}

// completeInventorySnapshot is the snapshot a read serves. Reads are never
// refused for a transfer in progress: a frozen zone is still on its source,
// as of its freeze, and a region not installed yet is read as this disk
// holds it. This disk's copy can lag writes on receivers: a mesh inventory
// also reads those receivers, captured in the page's same MVCC snapshot,
// before returning a complete result. Placement errors route the read to
// the vnode that holds the zone.
func (s *Store) completeInventorySnapshot(ctx context.Context, tx *Tx, region tree.Region) (*causalSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cached, err := s.causalSnapshot(tx)
	if err != nil {
		return nil, err
	}
	for _, transfer := range cached.state.Transfers {
		if transfer.Frozen && incomingNeedsSource(cached, transfer) {
			if _, intersects := transfer.Certificate.Outputs[0].Region.Intersect(region); intersects {
				return nil, ErrNotReady
			}
		}
	}
	leaves, err := cached.replica.Leaves(region)
	if err != nil {
		return nil, err
	}
	for _, token := range leaves {
		grant, err := cached.replica.Grant(token)
		if err != nil {
			return nil, err
		}
		if grant.Holder.VNode != s.node || grant.Holder.Storage != cached.storageID {
			continue
		}
		if err := cached.placed(); err != nil {
			return nil, err
		}
		// The rows of a region not installed yet are still on its source: the
		// mesh forwards the read there (IncomingSource).
		if !installedToken(cached.state, token) {
			return nil, ErrNotReady
		}
	}
	return cached, nil
}

// A referred disk may serve early installed points without a complete regional
// install. But if it has installed a live regional right and is not its active
// physical placement yet, an empty response would conceal durable bytes.
func (s *Store) delegatedInventorySnapshot(tx *Tx, region tree.Region) (*causalSnapshot, error) {
	cached, err := s.causalSnapshot(tx)
	if err != nil {
		return nil, err
	}
	if placed := cached.placed(); placed != nil {
		tokens, err := cached.replica.Leaves(region)
		if err != nil {
			return nil, err
		}
		for _, token := range tokens {
			grant, err := cached.replica.Grant(token)
			if err != nil {
				return nil, err
			}
			if grant.Holder.Storage == cached.storageID && grant.Holder.VNode == s.node && installedToken(cached.state, token) {
				return nil, placed
			}
		}
	}
	return cached, nil
}

// inventoryReferrals are required incoming sources, open point receivers and
// durable regional successors that may hold writes absent from this disk's copy. Read them in the inventory transaction: completing a transfer
// between separate reads could erase a required receiver from an older page.
func inventoryReferrals(tx *Tx, cached *causalSnapshot, region tree.Region) ([]causal.Holder, error) {
	var out []causal.Holder
	seen := map[causal.Holder]bool{}
	add := func(h causal.Holder) {
		if !seen[h] {
			seen[h] = true
			out = append(out, h)
		}
	}
	delegations, err := readDelegations(tx)
	if err != nil {
		return nil, err
	}
	for _, d := range delegations {
		if _, intersects := d.Region.Intersect(region); intersects {
			holder := d.Holder
			_, placement, err := cached.replica.Placement(holder.VNode)
			// A newly authored return may target a previously used endpoint.
			// Do not redirect that intent using the very placement it supersedes.
			if err == nil && placement != d.Placement {
				holder = cached.replica.ForwardPlacement(holder)
			}
			add(holder)
		}
	}
	for op, t := range cached.state.Transfers {
		if incomingNeedsSource(cached, t) {
			if _, intersects := t.Certificate.Outputs[0].Region.Intersect(region); intersects {
				add(t.Certificate.From)
			}
		}
		if t.Installed || t.Certificate.From.Storage != cached.storageID || len(t.Certificate.Outputs) == 0 {
			continue
		}
		if _, intersects := t.Certificate.Outputs[0].Region.Intersect(region); !intersects {
			continue
		}
		flipped := t.Emitted
		if !flipped {
			if err := eachZoneState(tx, cached.state, op, func(st ZoneState) bool {
				flipped = st.Transferred
				return !flipped
			}); err != nil {
				return nil, err
			}
		}
		if flipped {
			add(t.Certificate.Outputs[0].Holder)
		}
	}
	return out, nil
}

// Only a still-relevant incoming reservation needs its source. An obsolete
// warm reservation cannot keep redirecting reads after its parent was consumed.
func incomingNeedsSource(cached *causalSnapshot, t CausalTransfer) bool {
	c := t.Certificate
	if t.Installed || len(c.Outputs) == 0 || c.Outputs[0].Holder.Storage != cached.storageID || c.From.Storage == cached.storageID {
		return false
	}
	parent, _ := cached.replica.AuthorityStatus(c.Previous, c.Op)
	child, _ := cached.replica.AuthorityStatus(causal.Token{Certificate: c.Digest(), Index: 0}, c.Op)
	return parent || child
}

// IncomingSource is the sender of a transfer to this disk not installed yet:
// the disk that still holds, and serves, its rows.
func (s *Store) IncomingSource(region tree.Region) (source causal.Holder, found bool, err error) {
	err = s.view(func(tx *Tx) error {
		cached, err := s.causalSnapshot(tx)
		if err != nil {
			return err
		}
		for _, t := range cached.state.Transfers {
			if incomingNeedsSource(cached, t) {
				if _, intersects := t.Certificate.Outputs[0].Region.Intersect(region); intersects {
					source, found = t.Certificate.From, true
					break
				}
			}
		}
		return nil
	})
	return source, found, err
}
