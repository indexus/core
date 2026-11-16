package storage

import (
	"context"
	"errors"
	"maps"
	"sort"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
)

// NormalizeSnapshots sorts snapshots by collection, then location.
func NormalizeSnapshots(snaps []Snapshot) {
	sort.Slice(snaps, func(i, j int) bool {
		if snaps[i].Zone.Collection != snaps[j].Zone.Collection {
			return snaps[i].Zone.Collection < snaps[j].Zone.Collection
		}
		return snaps[i].Zone.Location < snaps[j].Zone.Location
	})
}

func mergeKeepZoneFlags(old, incoming map[string]ZoneState) map[string]ZoneState {
	out := make(map[string]ZoneState, len(old)+len(incoming))
	maps.Copy(out, old)
	for k, st := range incoming {
		cur := out[k]
		if st.Zone.Collection != "" && st.Zone.Location != "" {
			cur.Zone = st.Zone
		}
		cur.Frozen = cur.Frozen || st.Frozen
		cur.Sealed = cur.Sealed || st.Sealed
		cur.Transferred = cur.Transferred || st.Transferred
		cur.Installed = cur.Installed || st.Installed
		out[k] = cur
	}
	return out
}

func mergeZoneStates(old map[string]ZoneState, snaps []Snapshot, frozen bool) map[string]ZoneState {
	out := make(map[string]ZoneState, len(old)+len(snaps))
	maps.Copy(out, old)
	for _, snap := range snaps {
		key := sealKey(snap.Zone)
		st := out[key]
		st.Zone = snap.Zone
		if frozen {
			st.Frozen = true
		}
		out[key] = st
	}
	return out
}

// outgoingFrozen is whether a transfer out of this disk fences z, at either
// level: its zone is frozen and not yet transferred, or the region around it
// is frozen, its certificate not yet emitted, and z not yet transferred.
func outgoingFrozen(state CausalState, z protocol.ZoneKey, storageID string) bool {
	key := sealKey(z)
	for _, transfer := range state.Transfers {
		if transfer.Certificate.From.Storage != storageID {
			continue
		}
		st, ok := transfer.Zones[key]
		if ok && st.Frozen && !st.Transferred {
			return true
		}
		if transfer.Frozen && !transfer.Emitted && covers(transfer.Certificate, z.ID) && !(ok && st.Transferred) {
			return true
		}
	}
	return false
}

// outgoingTransfer is the transfer this vnode hands out under operation.
func (s *Store) outgoingTransfer(state CausalState, operation string) (CausalTransfer, error) {
	transfer, ok := state.Transfers[operation]
	if !ok {
		return transfer, ErrNotReady
	}
	if transfer.Certificate.From.VNode != s.node {
		return transfer, ErrNotOwner
	}
	return transfer, nil
}

// incomingTransfer is the transfer received under operation, with maps to
// record its zones in.
func incomingTransfer(state *CausalState, operation string) CausalTransfer {
	if state.Transfers == nil {
		state.Transfers = map[string]CausalTransfer{}
	}
	transfer := state.Transfers[operation]
	if transfer.Zones == nil {
		transfer.Zones = map[string]ZoneState{}
	}
	return transfer
}

func descendantsTransferred(zones map[string]ZoneState, parent protocol.ZoneKey) bool {
	for _, st := range zones {
		if parent.IsAncestorOf(st.Zone) && !st.Transferred {
			return false
		}
	}
	return true
}

// migrationZonesBucket is a durable discovery journal, never a write fence.
// New zones join a warm transfer without rewriting its entire control document.
// Freeze/emit operations fold this journal into authoritative per-zone state.
var migrationZonesBucket = []byte("causal-migration-zones")

func (s *Store) noteMigrationZone(tx *Tx, z protocol.ZoneKey) error {
	cached, err := s.causalSnapshot(tx)
	if err != nil {
		return err
	}
	for op, transfer := range cached.state.Transfers {
		if transfer.Emitted || transfer.Frozen || transfer.Certificate.From.VNode != s.node || !covers(transfer.Certificate, z.ID) {
			continue
		}
		if _, ok := transfer.Zones[sealKey(z)]; ok {
			continue
		}
		// The canonical key preserves collection and path when geometric IDs alias.
		if err := tx.put(key(migrationZonesBucket, []byte(op), zoneBytes(z)), []byte{1}); err != nil {
			return err
		}
	}
	return nil
}

func mergeMigrationZones(tx *Tx, state *CausalState) error {
	for op, transfer := range state.Transfers {
		zones := key(migrationZonesBucket, []byte(op))
		var failed error
		err := tx.each(zones, "", func(path string, _ []byte) bool {
			var zone protocol.ZoneKey
			if zone, failed = zoneFromBytes(unescape(path[len(zones):])); failed != nil {
				return false
			}
			if transfer.Zones == nil {
				transfer.Zones = map[string]ZoneState{}
			}
			// Journal entries cannot overwrite a freeze, transfer or install decision.
			if _, exists := transfer.Zones[sealKey(zone)]; !exists {
				transfer.Zones[sealKey(zone)] = ZoneState{Zone: zone}
			}
			return true
		})
		if err = errors.Join(err, failed); err != nil {
			return err
		}
		state.Transfers[op] = transfer
	}
	return nil
}

func dropMigrationZones(tx *Tx, operation string) error {
	return tx.drop(key(migrationZonesBucket, []byte(operation)))
}

func (s *Store) FreezeRegion(operation string) (CausalTransfer, error) {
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
func (s *Store) FreezeZones(operation string, zones []protocol.ZoneKey) ([]Snapshot, error) {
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
		if transfer.Zones == nil {
			transfer.Zones = map[string]ZoneState{}
		}
		for i, zone := range zones {
			if !covers(transfer.Certificate, zone.ID) {
				return ErrConflict
			}
			key := sealKey(zone)
			st := transfer.Zones[key]
			st.Zone = zone
			if st.Frozen {
				// A retry returns the fenced snapshot. Without its row, the
				// bytes, fenced since, are read again.
				if existing, e := transferSnapshot(tx, operation, zone); e == nil {
					snaps[i] = existing
					continue
				}
			} else if !descendantsTransferred(transfer.Zones, zone) {
				return ErrNotReady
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
			transfer.Zones[key] = st
			if err := putTransferSnapshot(tx, operation, snap); err != nil {
				return err
			}
		}
		stored := transfer
		stored.Snapshots = nil
		state.Transfers[operation] = stored
		return writeCausal(tx, state)
	})
	return snaps, err
}

func (s *Store) EmitZoneTransfers(operation string, zones []protocol.ZoneKey) ([]causal.ZoneTransfer, error) {
	if len(zones) == 0 {
		return nil, nil
	}
	out := make([]causal.ZoneTransfer, len(zones))
	err := s.updateCausal(func(tx *Tx, state CausalState) error {
		transfer, err := s.outgoingTransfer(state, operation)
		if err != nil {
			return err
		}
		authority, err := state.Authority()
		if err != nil {
			return err
		}
		for i, zone := range zones {
			key := sealKey(zone)
			st, ok := transfer.Zones[key]
			if !ok || !st.Frozen {
				return ErrNotReady
			}
			if !descendantsTransferred(transfer.Zones, zone) {
				return ErrNotReady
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
			zt := causal.ZoneTransfer{
				Operation:  operation,
				Zone:       zone,
				From:       transfer.Certificate.From,
				To:         transfer.Certificate.Outputs[0].Holder,
				Seq:        barrier,
				DataDigest: causal.Digest(seal.Digest),
			}
			if st.Transferred {
				for _, existing := range state.Delta.ZoneTransfers {
					if existing.Operation == operation && existing.Zone.Collection == zone.Collection && existing.Zone.Location == zone.Location {
						zt = existing
						break
					}
				}
				out[i] = zt
				continue
			}
			if err := authority.AddZoneTransfer(zt); err != nil {
				return err
			}
			state.Delta.ZoneTransfers = append(state.Delta.ZoneTransfers, zt)
			st.Transferred = true
			st.Zone = zone
			transfer.Zones[key] = st
			out[i] = zt
		}
		stored := transfer
		stored.Snapshots = nil
		state.Transfers[operation] = stored
		return writeCausal(tx, state)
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
		if receiverClosed(tx, state) {
			allInstalled := true
			for _, snap := range snaps {
				if !state.Transfers[operation].Zones[sealKey(snap.Zone)].Installed {
					allInstalled = false
				}
			}
			if allInstalled {
				return nil
			}
			return ErrNotReady
		}
		transfer := incomingTransfer(&state, operation)
		changed := false
		for _, snap := range snaps {
			key := sealKey(snap.Zone)
			st := transfer.Zones[key]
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
			transfer.Zones[key] = st
			changed = true
		}
		if !changed {
			return nil
		}
		state.Transfers[operation] = transfer
		return s.writeCausalChecked(tx, state)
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
		replica, err := state.Replica()
		if err != nil {
			return err
		}
		if err := replica.Merge(causal.TopologyDelta{ZoneTransfers: zts}); err != nil {
			return err
		}
		state.Delta = replica.DeltaSince(nil)
		transfer := incomingTransfer(&state, operation)
		for _, zt := range zts {
			if zt.Operation != operation {
				return ErrConflict
			}
			if zt.To.VNode != s.node || zt.To.Storage != identity {
				return ErrNotOwner
			}
			key := sealKey(zt.Zone)
			st := transfer.Zones[key]
			if st.Installed {
				continue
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
			receipt := Receipt{Source: zt.From.VNode, Target: s.node, Seal: *header.Certified}
			if err := s.installStagedZone(tx, operation, receipt); err != nil {
				return err
			}
			st.Zone = zt.Zone
			st.Sealed = true
			st.Transferred = true
			st.Installed = true
			transfer.Zones[key] = st
		}
		state.Transfers[operation] = transfer
		return s.writeCausalChecked(tx, state)
	})
}
