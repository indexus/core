package storage

import (
	"context"
	"errors"
	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/tree"
)

func isRootLocation(loc string) bool { return loc == "" || loc == tree.BASE64.Root() }
func restageSnapshot(tx *Tx, operation, source string, snap Snapshot) error {
	existing, header, err := stagedFrom(tx, operation, snap.Zone, source)
	if err != nil && err != ErrNotReady {
		return err
	}
	if err == nil {
		// Certification binds source, bytes and receipt ledger irreversibly, even
		// before installation. A duplicate may acknowledge it, never replace it.
		if header.Certified != nil {
			seal, err := snap.Seal()
			if err != nil {
				return err
			}
			if *header.Certified != seal {
				return ErrConflict
			}
			return nil
		}
		// An uncertified warm copy can advance to the final snapshot, but a late
		// snapshot must not discard mutations already mirrored at the receiver.
		if snap.Seq < existing.seq(tx) {
			return ErrSequence
		}
		if err := tx.drop(string(existing)); err != nil {
			return err
		}
	}
	return stageSnapshot(tx, operation, source, snap)
}

// Batch operations are atomic; an empty batch is a side-effect-free no-op.
func (s *Store) FreezeZones(operation causal.TransferID, zones []tree.ZoneKey) ([]Snapshot, error) {
	if len(zones) == 0 {
		return nil, nil
	}
	snaps := make([]Snapshot, len(zones))
	err := s.updateCausal(func(tx *Tx, state CausalState) error {
		transfer, err := s.outgoingTransfer(state, operation)
		if err != nil {
			return err
		}
		if !transfer.Discovered || transfer.Phase < causal.TransferReady {
			return ErrNotReady
		}
		if transfer.Phase >= causal.TransferIssued {
			return ErrConflict
		}
		for i, zone := range zones {
			if !covers(transfer.Cession, zone.ID) {
				return ErrConflict
			}
			st, _, err := zoneStateOf(tx, state, operation, zone)
			if err != nil {
				return err
			}
			st.Zone = zone
			if st.Frozen {
				// A retry returns the fenced snapshot. Without its row, the
				// bytes, fenced since, are read again.
				if existing, e := transferSnapshot(tx, operation, zone); e == nil {
					snaps[i] = existing
					continue
				}
			} else if ready, err := zoneReady(tx, state, operation, zone); err != nil || !ready {
				return errors.Join(err, ErrNotReady)
			}
			snap, err := s.liveSnapshot(context.Background(), tx, zone, true)
			if err != nil {
				return err
			}
			snaps[i] = snap
			if st.Frozen {
				continue
			}
			st.Frozen = true
			if err := putZoneState(tx, operation, st); err != nil {
				return err
			}
			if err := putTransferSnapshot(tx, operation, snap); err != nil {
				return err
			}
		}
		var phaseErr error
		transfer.PermissionTransfer, phaseErr = causal.StartMoving(transfer.PermissionTransfer)
		if phaseErr != nil {
			return phaseErr
		}
		transfer.Snapshots = nil
		state.Transfers[operation] = transfer
		return writeCausal(tx, state)
	})
	return snaps, err
}

func (s *Store) EmitZoneTransfers(operation causal.TransferID, zones []tree.ZoneKey) ([]causal.ZoneTransfer, error) {
	if len(zones) == 0 {
		return nil, nil
	}
	out := make([]causal.ZoneTransfer, len(zones))
	err := s.updateCausal(func(tx *Tx, state CausalState) error {
		transfer, err := s.outgoingTransfer(state, operation)
		if err != nil {
			return err
		}
		for i, zone := range zones {
			st, ok, err := zoneStateOf(tx, state, operation, zone)
			if err != nil {
				return err
			}
			if !ok || !st.Frozen {
				return ErrNotReady
			}
			if ready, err := zoneReady(tx, state, operation, zone); err != nil || !ready {
				return errors.Join(err, ErrNotReady)
			}
			snap, err := transferSnapshot(tx, operation, zone)
			if err != nil {
				return err
			}
			seal, err := snap.Seal()
			if err != nil {
				return err
			}
			barrier := snap.Seq
			zt := causal.ZoneTransfer{Parent: transfer.Cession.Input.ID, Operation: operation, Ticket: transfer.Cession.Ticket, Zone: zone, From: transfer.Cession.Source, To: transfer.Cession.Target, Seq: barrier, DataDigest: causal.Digest(seal.Digest)}
			if st.Transferred {
				existing, ok, err := zoneTransferOf(tx, state, operation, zone)
				if err != nil {
					return err
				}
				if ok {
					zt = existing
				}
				out[i] = zt
				continue
			}
			// The fact stays on this disk and the receiver's (XFER-KEYS-1),
			// not in the knowledge: a batch writes O(batch).
			if err := putZoneTransfer(tx, zt); err != nil {
				return err
			}
			st.Transferred = true
			st.Zone = zone
			if err := putZoneState(tx, operation, st); err != nil {
				return err
			}
			out[i] = zt
		}
		return nil // rows only: the control document does not change
	})
	return out, err
}

func (s *Store) StageZones(operation causal.TransferID, source string, snaps []Snapshot) error {
	if len(snaps) == 0 {
		return nil
	}
	return s.updateCausal(func(tx *Tx, state CausalState) error {
		if t, ok := state.Transfers[operation]; ok && t.Phase == causal.TransferCancelled {
			return nil
		}

		if t, ok := state.Transfers[operation]; !ok || t.Phase < causal.TransferReady {
			return ErrNotReady
		}
		// After the region install every zone of the operation is mounted and
		// its per-zone states are compacted away: a delayed copy is moot.
		if state.Transfers[operation].Phase == causal.TransferInstalled {
			return nil
		}
		if receiverClosed(tx, state) {
			allInstalled := true
			for _, snap := range snaps {
				st, _, err := zoneStateOf(tx, state, operation, snap.Zone)
				if err != nil {
					return err
				}
				if !st.Installed {
					allInstalled = false
				}
			}
			if allInstalled {
				return nil
			}
			return ErrReceiverClosed
		}
		changed := false
		for _, snap := range snaps {
			st, _, err := zoneStateOf(tx, state, operation, snap.Zone)
			if err != nil {
				return err
			}
			// Installation is irreversible. A delayed copy must not replace the
			// certified base, or recreate staging after regional completion.
			if st.Installed {
				continue
			}
			if err := restageSnapshot(tx, operation.String(), source, snap); err != nil {
				return err
			}
			if err := certifySnapshot(tx, operation.String(), source, snap); err != nil {
				return err
			}
			st.Zone = snap.Zone
			st.Sealed = true
			if err := putZoneState(tx, operation, st); err != nil {
				return err
			}
			changed = true
		}
		if !changed {
			return nil
		}
		return s.checkCapacity(tx)
	})
}

// CertifyZones checks the already durable copy against the donor's final seals.
// No record or receipt crosses the wire again during this step.
func (s *Store) CertifyZones(operation causal.TransferID, source string, seals []ZoneSeal) error {
	if len(seals) == 0 {
		return nil
	}
	return s.updateCausal(func(tx *Tx, state CausalState) error {
		if t, ok := state.Transfers[operation]; ok && t.Phase == causal.TransferCancelled {
			return nil
		}

		if t, ok := state.Transfers[operation]; !ok || t.Phase < causal.TransferReady {
			return ErrNotReady
		}
		if state.Transfers[operation].Phase == causal.TransferInstalled {
			return nil
		}
		changed := false
		for _, seal := range seals {
			st, _, err := zoneStateOf(tx, state, operation, seal.Zone)
			if err != nil {
				return err
			}
			if st.Installed {
				continue
			}
			if receiverClosed(tx, state) {
				return ErrReceiverClosed
			}
			if err := certifyZone(tx, operation.String(), source, seal); err != nil {
				return err
			}
			st.Zone, st.Sealed = seal.Zone, true
			if err := putZoneState(tx, operation, st); err != nil {
				return err
			}
			changed = true
		}
		if !changed {
			return nil
		}
		return s.checkCapacity(tx)
	})
}

func (s *Store) InstallZones(operation causal.TransferID, zts []causal.ZoneTransfer) error {
	if len(zts) == 0 {
		return nil
	}
	return s.updateCausal(func(tx *Tx, state CausalState) error {
		if t, ok := state.Transfers[operation]; ok && t.Phase == causal.TransferCancelled {
			return nil
		}

		// A delayed per-zone install after the region install must never mount
		// the old bytes again over later acknowledged writes.
		if state.Transfers[operation].Phase == causal.TransferInstalled {
			return nil
		}
		identity := storageID(tx)
		for _, zt := range zts {
			current, exists := state.Transfers[operation]
			var slot *causal.PermissionTransfer
			if exists {
				slot = &current.PermissionTransfer
			}
			c := current.Cession
			c.Ticket = zt.Ticket
			if !exists {
				if zt.Ticket > 0 && zt.Ticket <= state.Permissions.Sequence {
					continue
				}
				return ErrNotReady
			}
			status, inspectErr := state.Permissions.Inspect(c, slot, causal.Owner{VNode: s.node, Storage: identity})
			if inspectErr != nil {
				return inspectErr
			}
			if status == causal.TicketClosed {
				continue
			}
			if zt.Operation != operation {
				return ErrConflict
			}
			if zt.To.VNode != s.node || zt.To.Storage != identity {
				return ErrNotOwner
			}
			st, _, err := zoneStateOf(tx, state, operation, zt.Zone)
			if err != nil {
				return err
			}
			if st.Installed {
				continue
			}
			t := state.Transfers[operation]
			if t.Phase < causal.TransferReady || t.Cession.Ticket != zt.Ticket || t.Cession.Input.ID != zt.Parent || t.Cession.Source != zt.From || t.Cession.Target != zt.To || !t.Cession.Region.Contains(zt.Zone.ID) {
				return ErrConflict
			}

			_, header, err := stagedZone(tx, operation.String(), zt.Zone)
			if err != nil {
				return err
			}
			if header.Certified == nil {
				return ErrNotReady
			}
			if header.Certified.Zone != zt.Zone || header.Certified.Seq != zt.Seq || causal.Digest(header.Certified.Digest) != zt.DataDigest {
				return ErrSequence
			}
			if err := putZoneTransfer(tx, zt); err != nil {
				return err
			}
			receipt := Receipt{Source: zt.From.VNode, Target: s.node, Seal: *header.Certified}
			if err := s.installStagedZone(tx, operation.String(), receipt); err != nil {
				return err
			}
			st.Zone = zt.Zone
			st.Sealed = true
			st.Transferred = true
			st.Installed = true
			if err := putZoneState(tx, operation, st); err != nil {
				return err
			}
		}
		t := state.Transfers[operation]
		var phaseErr error
		t.PermissionTransfer, phaseErr = causal.StartMoving(t.PermissionTransfer)
		if phaseErr != nil {
			return phaseErr
		}
		state.Permissions.EndpointEpoch = max(state.Permissions.EndpointEpoch, t.Cession.Target.Epoch)
		state.Transfers[operation] = t
		if err := writeCausal(tx, state); err != nil {
			return err
		}
		return s.checkCapacity(tx)
	})
}
func (s *Store) noteMigrationZone(tx *Tx, z tree.ZoneKey) error {
	c, e := s.causalSnapshot(tx)
	if e != nil {
		return e
	}
	for id, t := range c.state.Transfers {
		if t.Cession.Source.Storage != c.storageID || t.Phase >= causal.TransferSealed || !t.Cession.Region.Contains(z.ID) {
			continue
		}
		if _, ok, e := zoneStateOf(tx, c.state, id, z); e != nil {
			return e
		} else if !ok {
			if e = putZoneState(tx, id, ZoneState{Zone: z}); e != nil {
				return e
			}
		}
	}
	return nil
}
func (s *Store) FreezeRegion(id causal.TransferID) (CausalTransfer, error) {
	return s.fenceGranularRegion(id, false)
}
