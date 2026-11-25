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
func inventoryCoverage(tx *Tx, c *causalSnapshot, region tree.Region) ([]tree.Region, error) {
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
	for id, t := range c.state.Transfers {
		if t.Cession.Target.Storage != c.storageID || t.Phase < causal.TransferMoving || t.Phase >= causal.TransferInstalled {
			continue
		}
		if e := eachZoneState(tx, c.state, id, func(st ZoneState) bool {
			if st.Installed {
				if piece, ok := tree.Point(st.Zone.ID).Intersect(region); ok {
					out = append(out, piece)
				}
			}
			return true
		}); e != nil {
			return nil, e
		}
	}
	return out, nil
}
func inventoryReferrals(tx *Tx, c *causalSnapshot, region tree.Region) ([]RegionReferral, error) {
	var out []RegionReferral
	add := func(r tree.Region, h causal.Endpoint) error {
		if piece, ok := r.Intersect(region); ok {
			h, e := c.membership.Resolve(h)
			if e != nil {
				return e
			}
			for _, old := range out {
				if old.Region == piece && old.Endpoint == h {
					return nil
				}
			}
			out = append(out, RegionReferral{piece, h})
		}
		return nil
	}
	ds, e := readDelegations(tx)
	if e != nil {
		return nil, e
	}
	for _, d := range ds {
		if e = add(d.Region, d.Holder); e != nil {
			return nil, e
		}
	}
	for id, t := range c.state.Transfers {
		if t.Phase >= causal.TransferInstalled {
			continue
		}
		if t.Cession.Target.Storage == c.storageID {
			if e = add(t.Cession.Region, t.Cession.Source); e != nil {
				return nil, e
			}
		} else if t.Cession.Source.Storage == c.storageID {
			if t.Phase >= causal.TransferIssued {
				if e = add(t.Cession.Region, t.Cession.Target); e != nil {
					return nil, e
				}
			} else {
				var referralErr error
				if e = eachZoneState(tx, c.state, id, func(st ZoneState) bool {
					if st.Transferred {
						referralErr = add(tree.Point(st.Zone.ID), t.Cession.Target)
					}
					return referralErr == nil
				}); e != nil {
					return nil, e
				}
				if referralErr != nil {
					return nil, referralErr
				}
			}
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
