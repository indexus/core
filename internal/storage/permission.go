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
	return s.writableIn(tx, cached, z)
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
// carries a writable decision across transactions. tx reads the per-zone
// transfers this disk holds (XFER-KEYS-1); nil only where no transfer can be
// in progress.
func (s *Store) writableIn(tx *Tx, cached *causalSnapshot, z protocol.ZoneKey) error {
	if err := cached.placed(); err != nil {
		return err
	}
	holder, token, err := zoneHolder(tx, cached.replica, z)
	if err != nil {
		return err
	}
	if holder.Storage != cached.storageID || holder.VNode != s.node {
		return ErrNotOwner
	}
	// Every outgoing fence is checked before any historical installation.
	// A zone can have many transfer entries after successive splits; selecting
	// one arbitrary map entry lets an old Installed flag bypass a new freeze.
	if outgoingFrozen(cached.state, z, cached.storageID) {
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
	key := sealKey(z)
	proofs := cached.state.Delta.ZoneTransfers
	if tx != nil {
		local, err := zoneTransfersOf(tx, z)
		if err != nil {
			return err
		}
		proofs = append(local, proofs...)
	}
	for _, proof := range proofs {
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
