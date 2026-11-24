package storage

import (
	"context"
	"errors"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/tree"
)

func isRootLocation(loc string) bool { return loc == "" || loc == tree.BASE64.Root() }

// noteMigrationZone gives a zone born during a warm transfer its state row,
// in the transaction of its first write, so the freeze waves see it. A row
// never replaces one already there: it cannot undo a freeze, transfer or
// install decision.
func (s *Store) noteMigrationZone(tx *Tx, z tree.ZoneKey) error {
	cached, err := s.causalSnapshot(tx)
	if err != nil {
		return err
	}
	for op, transfer := range cached.state.Transfers {
		if transfer.Emitted || transfer.Frozen || transfer.Certificate.From.VNode != s.node || !covers(transfer.Certificate, z.ID) {
			continue
		}
		if _, ok, err := zoneStateOf(tx, cached.state, op, z); err != nil || ok {
			if err != nil {
				return err
			}
			continue
		}
		if err := putZoneState(tx, op, ZoneState{Zone: z}); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) FreezeRegion(operation string) (CausalTransfer, error) {
	state, err := s.CausalState()
	if err != nil {
		return CausalTransfer{}, err
	}
	if state.Transfers[operation].Granular {
		return s.fenceGranularRegion(operation, false)
	}
	transfer, ok, err := s.LoadCausalTransfer(operation)
	if err != nil {
		return CausalTransfer{}, err
	}
	if !ok || len(transfer.Certificate.Outputs) == 0 {
		return CausalTransfer{}, ErrNotReady
	}
	return s.PrepareCausal(operation, transfer.Certificate.Previous, transfer.Certificate.Outputs[0].Holder, transfer.Certificate.Outputs[0].Region)
}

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
func (s *Store) FreezeZones(operation string, zones []tree.ZoneKey) ([]Snapshot, error) {
	if len(zones) == 0 {
		return nil, nil
	}
	snaps := make([]Snapshot, len(zones))
	err := s.updateCausal(func(tx *Tx, state CausalState) error {
		transfer, err := s.outgoingTransfer(state, operation)
		if err != nil {
			return err
		}
		if transfer.Emitted {
			return ErrConflict
		}
		for i, zone := range zones {
			if !covers(transfer.Certificate, zone.ID) {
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
		if transfer.ZonesFrozen {
			return nil // the rows are the batch's whole write (XFER-KEYS-1)
		}
		transfer.ZonesFrozen = true
		transfer.Snapshots = nil
		state.Transfers[operation] = transfer
		return writeCausal(tx, state)
	})
	return snaps, err
}

func (s *Store) EmitZoneTransfers(operation string, zones []tree.ZoneKey) ([]causal.ZoneTransfer, error) {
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
			authority, e := state.Authority()
			if e != nil {
				return e
			}
			zt := causal.ZoneTransfer{Parent: transfer.Certificate.Previous, ParentDot: authority.Creation(transfer.Certificate.Previous),
				Operation:  operation,
				Zone:       zone,
				From:       transfer.Certificate.From,
				To:         transfer.Certificate.Outputs[0].Holder,
				Seq:        barrier,
				DataDigest: causal.Digest(seal.Digest),
			}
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

func (s *Store) StageZones(operation, source string, snaps []Snapshot) error {
	if len(snaps) == 0 {
		return nil
	}
	return s.updateCausal(func(tx *Tx, state CausalState) error {
		// After the region install every zone of the operation is mounted and
		// its per-zone states are compacted away: a delayed copy is moot.
		if state.Transfers[operation].Installed {
			return nil
		}
		if state.Delta.Checkpoint != nil && state.Transfers[operation].Certificate.Operation == "" {
			return ErrNotReady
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
			if err := restageSnapshot(tx, operation, source, snap); err != nil {
				return err
			}
			if err := certifySnapshot(tx, operation, source, snap); err != nil {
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
		return s.recordIncoming(tx, state, operation)
	})
}

// CertifyZones checks the already durable copy against the donor's final seals.
// No record or receipt crosses the wire again during this step.
func (s *Store) CertifyZones(operation, source string, seals []ZoneSeal) error {
	if len(seals) == 0 {
		return nil
	}
	return s.updateCausal(func(tx *Tx, state CausalState) error {
		if state.Transfers[operation].Installed {
			return nil
		}
		if state.Delta.Checkpoint != nil && state.Transfers[operation].Certificate.Operation == "" {
			return ErrNotReady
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
			if err := certifyZone(tx, operation, source, seal); err != nil {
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
		return s.recordIncoming(tx, state, operation)
	})
}

func (s *Store) InstallZones(operation string, zts []causal.ZoneTransfer) error {
	if len(zts) == 0 {
		return nil
	}
	return s.updateCausal(func(tx *Tx, state CausalState) error {
		// A delayed per-zone install after the region install must never mount
		// the old bytes again over later acknowledged writes.
		if state.Transfers[operation].Installed {
			return nil
		}
		identity := storageID(tx)
		for _, zt := range zts {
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
			cached, err := s.causalSnapshot(tx)
			if err != nil {
				return err
			}
			_, parent, err := cached.replica.HolderOfZone(zt.Zone)
			if err != nil {
				return err
			}
			if zt.Parent != (causal.Token{}) {
				grant, err := cached.replica.Grant(parent)
				if err != nil || parent != zt.Parent || grant.Holder != zt.From {
					return ErrConflict
				}
			} else if state.Delta.Checkpoint != nil {
				return ErrConflict
			}
			_, header, err := stagedZone(tx, operation, zt.Zone)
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
			if err := s.installStagedZone(tx, operation, receipt); err != nil {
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
		return s.recordIncoming(tx, state, operation)
	})
}
