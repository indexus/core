package storage

import (
	"context"
	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/tree"
)

type RegionReferral struct {
	Region   tree.Region
	Endpoint causal.Endpoint
}

func (s *Store) CausalInventoryPrefix(collection, prefix string) ([]Snapshot, error) {
	z, e := tree.NewZoneKey(collection, prefix)
	if e != nil {
		return nil, e
	}
	return s.causalInventory(&z)
}
func (s *Store) causalInventory(q *tree.ZoneKey) ([]Snapshot, error) {
	return read(s, func(tx *Tx) ([]Snapshot, error) {
		if _, e := s.completeInventorySnapshot(context.Background(), tx, inventoryQueryRegion(q)); e != nil {
			return nil, e
		}
		return s.inventoryScan(context.Background(), tx, false, q, 0, nil)
	})
}
func (s *Store) completeInventorySnapshot(ctx context.Context, tx *Tx, region tree.Region) (*causalSnapshot, error) {
	if e := ctx.Err(); e != nil {
		return nil, e
	}
	return s.causalSnapshot(tx)
}

// A point permission is canonical-zone specific. Geometric IDs may alias
// ancestors, so only an exact maximum-depth query can claim its whole address
// scope without asking the incoming source about other canonical zones.
func installedExactPoint(tx *Tx, c *causalSnapshot, query *tree.ZoneKey) (bool, error) {
	if query == nil || inventoryQueryRegion(query).Mask != tree.FullMask {
		return false, nil
	}
	for id, t := range c.state.Transfers {
		if t.Cession.Target.Storage != c.storageID || t.Phase < causal.TransferMoving || t.Phase >= causal.TransferInstalled || !t.Cession.Region.Contains(query.ID) {
			continue
		}
		st, _, e := zoneStateOf(tx, c.state, id, *query)
		if e != nil {
			return false, e
		}
		if st.Installed {
			return true, nil
		}
	}
	return false, nil
}
func inventoryCoverage(tx *Tx, c *causalSnapshot, region tree.Region, query *tree.ZoneKey) ([]tree.Region, error) {
	var out []tree.Region
	for _, r := range c.state.Permissions.Native {
		if piece, ok := r.Region.Intersect(region); ok {
			out = append(out, piece)
		}
	}
	for _, t := range c.state.Transfers {
		if t.Cession.Source.Storage == c.storageID && t.Phase < causal.TransferInstalled {
			if piece, ok := t.Cession.Region.Intersect(region); ok {
				out = append(out, piece)
			}
		}
	}
	exact, e := installedExactPoint(tx, c, query)
	if e != nil {
		return nil, e
	}
	if exact {
		out = append(out, tree.Point(query.ID))
	}
	return out, nil
}
func subtractScopes(scope tree.Region, covered []tree.Region) []tree.Region {
	parts := []tree.Region{scope}
	for _, cover := range covered {
		var next []tree.Region
		for _, part := range parts {
			next = append(next, part.Subtract(cover)...)
		}
		parts = next
	}
	return parts
}
func inventoryReferrals(tx *Tx, c *causalSnapshot, region tree.Region, query *tree.ZoneKey) ([]RegionReferral, error) {
	var out []RegionReferral
	add := func(scope tree.Region, h causal.Endpoint) error {
		piece, ok := scope.Intersect(region)
		if !ok {
			return nil
		}
		h, e := c.membership.Resolve(h)
		if e != nil {
			return e
		}
		for _, old := range out {
			if old.Region == piece && old.Endpoint == h {
				return nil
			}
		}
		out = append(out, RegionReferral{Region: piece, Endpoint: h})
		return nil
	}
	var installed []tree.Region
	for _, r := range c.state.Permissions.Native {
		installed = append(installed, r.Region)
	}
	exact, e := installedExactPoint(tx, c, query)
	if e != nil {
		return nil, e
	}
	if exact {
		installed = append(installed, tree.Point(query.ID))
	}
	// The current directory is the ONLY regional read obligation: first
	// confirmed preload points at its source; first emission at its target;
	// native installation clears it. Completed/history operation records are
	// not routing state and cannot resurrect an obsolete mandatory holder.
	ds, e := readDelegations(tx)
	if e != nil {
		return nil, e
	}
	for _, d := range ds {
		for _, part := range subtractScopes(d.Region, installed) {
			if e = add(part, d.Holder); e != nil {
				return nil, e
			}
		}
	}
	for id, t := range c.state.Transfers {
		if t.Cession.Source.Storage != c.storageID || t.Phase >= causal.TransferIssued {
			continue
		}
		var covered []tree.Region
		for _, right := range c.state.Permissions.Native {
			if right.ID != t.Cession.Input.ID {
				covered = append(covered, right.Region)
			}
		}
		if exact {
			covered = append(covered, tree.Point(query.ID))
		}
		var failed error
		if e = eachZoneState(tx, c.state, id, func(st ZoneState) bool {
			if st.Transferred && containsInventoryQuery(query, st.Zone) {
				for _, part := range subtractScopes(tree.Point(st.Zone.ID), covered) {
					failed = add(part, t.Cession.Target)
					if failed != nil {
						return false
					}
				}
			}
			return true
		}); e != nil {
			return nil, e
		}
		if failed != nil {
			return nil, failed
		}
	}

	return out, nil
}
func (s *Store) IncomingSource(region tree.Region) (causal.Endpoint, bool, error) {
	var h causal.Endpoint
	var found bool
	e := s.view(func(tx *Tx) error {
		c, e := s.causalSnapshot(tx)
		if e != nil {
			return e
		}
		for _, t := range c.state.Transfers {
			if t.Cession.Target.Storage == c.storageID && t.Phase < causal.TransferInstalled {
				if _, ok := t.Cession.Region.Intersect(region); ok {
					h, found = t.Cession.Source, true
					break
				}
			}
		}
		return nil
	})
	return h, found, e
}
