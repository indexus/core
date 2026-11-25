package storage

import (
	"errors"
	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/tree"
)

func (s *Store) causalWritable(tx *Tx, z tree.ZoneKey) error {
	c, e := s.causalSnapshot(tx)
	if e != nil {
		return e
	}
	return s.writableIn(tx, c, z)
}
func (s *Store) writableIn(tx *Tx, c *causalSnapshot, z tree.ZoneKey) error {
	if frozen, e := outgoingFrozen(tx, c.state, z, c.storageID); e != nil || frozen {
		return errors.Join(e, ErrFrozen)
	}
	if r, ok := c.state.Permissions.At(z.ID); ok && r.Owner == (causal.Owner{VNode: s.node, Storage: c.storageID}) {
		return nil
	}
	for id, t := range c.state.Transfers {
		if t.Cession.Target.Storage != c.storageID || t.Phase < causal.TransferMoving || t.Phase == causal.TransferInstalled || !t.Cession.Region.Contains(z.ID) {
			continue
		}
		st, _, e := zoneStateOf(tx, c.state, id, z)
		if e != nil {
			return e
		}
		if st.Installed {
			return nil
		}
	}
	return ErrNotOwner
}
func (s *Store) readableIn(tx *Tx, c *causalSnapshot, z tree.ZoneKey) error {
	e := s.writableIn(tx, c, z)
	if errors.Is(e, ErrFrozen) {
		return nil
	}
	for _, t := range c.state.Transfers {
		if t.Cession.Source.Storage == c.storageID && t.Phase < causal.TransferInstalled && t.Cession.Region.Contains(z.ID) {
			return nil
		}
	}
	return e
}
