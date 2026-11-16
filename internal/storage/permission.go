package storage

import (
	"github.com/indexus/go-indexus-core/internal/protocol"
)

// This is the sole causal write-permission predicate. Routes, summaries and
// planner decisions cannot bypass it. ApplyRecord repeats it in the commit
// transaction; a preflight check alone never authorizes an ACK.
func (s *Store) causalWritable(tx *Tx, z protocol.ZoneKey) error {
	cached, err := s.causalSnapshot(tx)
	if err != nil {
		return err
	}
	return s.writableIn(cached, z)
}

// placed is nil when the vnode of this store is active and placed on this
// disk.
func (c *causalSnapshot) placed() error {
	switch {
	case !c.selfActive:
		return ErrNotReady
	case c.placementErr != nil:
		return c.placementErr
	case c.selfPlacement.Storage != c.storageID:
		return ErrNotOwner
	}
	return nil
}

// writableIn answers causalWritable against a snapshot already resolved for
// this transaction's exact control bytes. Inventory scans reuse that snapshot
// rather than resolving the same facts separately for every zone. It never
// carries a writable decision across transactions.
func (s *Store) writableIn(cached *causalSnapshot, z protocol.ZoneKey) error {
	if err := cached.placed(); err != nil {
		return err
	}
	holder, token, err := cached.replica.HolderOfZone(z)
	if err != nil {
		return err
	}
	if holder.Storage != cached.storageID || holder.VNode != s.node {
		return ErrNotOwner
	}
	// Every outgoing fence is checked before any historical installation.
	// A zone can have many transfer entries after successive splits; selecting
	// one arbitrary map entry lets an old Installed flag bypass a new freeze.
	key := sealKey(z)
	for _, transfer := range cached.state.Transfers {
		st, ok := transfer.Zones[key]
		if ok && st.Frozen && !st.Transferred && transfer.Certificate.From.Storage == cached.storageID {
			return ErrFrozen
		}
	}
	if regionFrozenFor(cached.state, z, cached.storageID) {
		return ErrFrozen
	}
	grant, err := cached.replica.Grant(token)
	if err != nil {
		return err
	}
	if grant.Holder == holder {
		if !installedToken(cached.state, token) {
			return ErrNotReady
		}
		// HolderOfZone returns a terminal token in this immutable proof graph.
		// A consumed ancestor is never a candidate, even if still installed.
		return nil
	}
	// A per-zone handoff overrides the leaf grant while that grant is still
	// unconsumed. Only the installation for that exact certified operation can
	// authorize this disk, never a previous arrival of the same zone.
	for _, proof := range cached.state.Delta.ZoneTransfers {
		if proof.Zone != z || proof.From != grant.Holder || proof.To != holder {
			continue
		}
		transfer, ok := cached.state.Transfers[proof.Operation]
		if ok && transfer.Zones[key].Installed {
			return nil
		}
	}
	return ErrNotReady
}
