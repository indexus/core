package storage

import (
	"encoding/json"
	"errors"
	"maps"
	"sort"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
)

// What both levels of the handoff share (docs/protocol/handoff.md). The
// steps stay apart: causal_zone.go flips one zone at a time, causal_data.go
// consolidates the region under one certificate, staging.go keeps the copies
// a receiver has not installed yet. This file holds the transfer state they
// read and write in common: lookups, fences, per-zone flags, and the frozen
// snapshot rows.

// mergeKeepZoneFlags folds incoming per-zone states into old ones. A flag,
// once set, stays set.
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

// mergeZoneStates records the zones of a region capture, frozen with it when
// the capture is the freeze.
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

// localHolder is whether h is this vnode on this disk.
func (s *Store) localHolder(tx *Tx, h causal.Holder) bool {
	return h.VNode == s.node && h.Storage == storageID(tx)
}

// covers is whether the region c hands out contains id. The transfer's
// region is its first output.
func covers(c causal.Certificate, id protocol.ID) bool {
	return len(c.Outputs) > 0 && c.Outputs[0].Region.Contains(id)
}

func coversAll(c causal.Certificate, snaps []Snapshot) bool {
	for _, snap := range snaps {
		if !covers(c, snap.Zone.ID) {
			return false
		}
	}
	return true
}

// allInstalled is whether every transfer this disk took part in, in or out,
// has reached its region install.
func allInstalled(state CausalState) bool {
	for _, transfer := range state.Transfers {
		if !transfer.Installed {
			return false
		}
	}
	return true
}

// The frozen snapshots of an outgoing transfer live outside the causal state
// blob, one row per zone under transferBucket/operation. Both levels of the
// handoff share these rows: FreezeZones writes one zone's snapshot as it
// fences it, EmitZoneTransfers reads it back, and the region level writes,
// reads and drops the whole inventory. The rows double as the work list of
// residual collection.

// NormalizeSnapshots sorts snapshots by collection, then location.
func NormalizeSnapshots(snaps []Snapshot) {
	sort.Slice(snaps, func(i, j int) bool {
		if snaps[i].Zone.Collection != snaps[j].Zone.Collection {
			return snaps[i].Zone.Collection < snaps[j].Zone.Collection
		}
		return snaps[i].Zone.Location < snaps[j].Zone.Location
	})
}

// inventoryDigest normalizes a region's snapshots in place and is the
// digest a region certificate commits to (DataDigest). Each zone of it is
// committed to by its own seal, which a ZoneTransfer carries instead.
func inventoryDigest(snaps []Snapshot) causal.Digest {
	NormalizeSnapshots(snaps)
	return causal.Hash(snaps)
}

// transferRows is the prefix of an operation's snapshot rows.
func transferRows(operation string) string { return key(transferBucket, []byte(operation)) }

func putTransferSnapshot(tx *Tx, operation string, snap Snapshot) error {
	return tx.putJSON(transferRows(operation)+element(zoneBytes(snap.Zone)), snap)
}

// transferSnapshot is one zone's frozen snapshot; ErrNotReady when the
// operation has none at all.
func transferSnapshot(tx *Tx, operation string, zone protocol.ZoneKey) (Snapshot, error) {
	rows := transferRows(operation)
	if !tx.any(rows) {
		return Snapshot{}, ErrNotReady
	}
	var snap Snapshot
	err := tx.readJSON(rows+element(zoneBytes(zone)), &snap)
	return snap, err
}

// storeTransfer writes the metadata into state and replaces the snapshot
// rows with transfer.Snapshots.
func storeTransfer(tx *Tx, state *CausalState, operation string, transfer CausalTransfer) error {
	snapshots := transfer.Snapshots
	transfer.Snapshots = nil
	state.Transfers[operation] = transfer
	if err := dropTransferSnapshots(tx, operation); err != nil {
		return err
	}
	for _, snap := range snapshots {
		if err := putTransferSnapshot(tx, operation, snap); err != nil {
			return err
		}
	}
	return nil
}

// loadTransfer is the transfer of state with its snapshot rows.
func loadTransfer(tx *Tx, state CausalState, operation string) (CausalTransfer, bool, error) {
	transfer, ok := state.Transfers[operation]
	if !ok {
		return transfer, false, nil
	}
	transfer.Snapshots = nil
	var failed error
	err := tx.each(transferRows(operation), "", func(_ string, raw []byte) bool {
		var snap Snapshot
		failed = json.Unmarshal(raw, &snap)
		transfer.Snapshots = append(transfer.Snapshots, snap)
		return failed == nil
	})
	return transfer, true, errors.Join(err, failed)
}

// dropTransferSnapshots releases the rows once the bytes have been installed
// or collected.
func dropTransferSnapshots(tx *Tx, operation string) error {
	return tx.drop(transferRows(operation))
}

func (s *Store) LoadCausalTransfer(operation string) (CausalTransfer, bool, error) {
	var transfer CausalTransfer
	var ok bool
	err := s.view(func(tx *Tx) error {
		state, err := readCausal(tx)
		if err != nil {
			return err
		}
		transfer, ok, err = loadTransfer(tx, state, operation)
		return err
	})
	return transfer, ok, err
}
