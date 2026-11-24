package storage

import (
	"encoding/json"
	"errors"
	"slices"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/tree"
)

// What both levels of the handoff share (docs/protocol/handoff.md). The
// steps stay apart: causal_zone.go flips one zone at a time, causal_data.go
// consolidates the region under one certificate, staging.go keeps the copies
// a receiver has not installed yet. This file holds the transfer state they
// read and write in common: lookups, fences, per-zone flags, and the frozen
// snapshot rows.

// outgoingFrozen is whether a transfer out of this disk fences z, at either
// level: its zone is frozen and not yet transferred, or the region around it
// is frozen, its certificate not yet emitted, and z not yet transferred.
func outgoingFrozen(tx *Tx, state CausalState, z tree.ZoneKey, storageID string) (bool, error) {
	for op, transfer := range state.Transfers {
		if transfer.Certificate.From.Storage != storageID || transfer.Installed {
			continue
		}
		st, ok, err := zoneStateOf(tx, state, op, z)
		if err != nil {
			return false, err
		}
		if ok && st.Frozen && !st.Transferred {
			return true, nil
		}
		if transfer.Frozen && !transfer.Emitted && covers(transfer.Certificate, z.ID) && !(ok && st.Transferred) {
			return true, nil
		}
	}
	return false, nil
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

// recordIncoming ends a receiver step that moved bytes: the transfer is
// recorded in the control document the first time only (its zones are rows),
// and capacity is checked.
func (s *Store) recordIncoming(tx *Tx, state CausalState, operation string) error {
	if _, ok := state.Transfers[operation]; !ok {
		if state.Transfers == nil {
			state.Transfers = map[string]CausalTransfer{}
		}
		state.Transfers[operation] = CausalTransfer{}
		if err := writeCausal(tx, state); err != nil {
			return err
		}
	}
	return s.checkCapacity(tx)
}

// A warm reservation and its final certificate share authority inputs/outputs;
// only the data commitment and barrier may advance before final staging.
func sameReservation(a, b causal.Certificate) bool {
	return a.Cluster == b.Cluster && a.Operation == b.Operation && a.Op == b.Op && a.Previous == b.Previous && a.From == b.From && slices.Equal(a.Additional, b.Additional) && slices.Equal(a.Outputs, b.Outputs)
}

// localHolder is whether h is this vnode on this disk.
func (s *Store) localHolder(tx *Tx, h causal.Holder) bool {
	return h.VNode == s.node && h.Storage == storageID(tx)
}

// covers is whether the region c hands out contains id. The transfer's
// region is its first output.
func covers(c causal.Certificate, id tree.ID) bool {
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
	slices.SortFunc(snaps, func(a, b Snapshot) int { return a.Zone.Compare(b.Zone) })
}

// inventoryDigest normalizes a region's snapshots in place and is the
// digest a warm offer commits to.
func inventoryDigest(snaps []Snapshot) causal.Digest {
	NormalizeSnapshots(snaps)
	return causal.Hash(snaps)
}

// zoneSeal is one zone of a frozen region with the digest of its seal, the
// value its ZoneTransfer carries (DataDigest).
type zoneSeal struct {
	Zone   tree.ZoneKey
	Digest causal.Digest
}

// regionDigest is what a frozen region certificate commits to (DataDigest):
// each zone of its inventory with its seal digest, in canonical order. A
// receiver checks it from the seals of the snapshots it is sent and from the
// ZoneTransfers of the zones it already installed, so the region stage
// carries only the zones that did not flip one by one. It carried every
// zone's bytes: 32 MB and more for a 60 000-zone split, refused by the mesh.
func regionDigest(seals []zoneSeal) causal.Digest {
	slices.SortFunc(seals, func(a, b zoneSeal) int { return a.Zone.Compare(b.Zone) })
	return causal.Hash(seals)
}

func sealsOf(snaps []Snapshot) ([]zoneSeal, error) {
	out := make([]zoneSeal, 0, len(snaps))
	for _, snap := range snaps {
		seal, err := snap.Seal()
		if err != nil {
			return nil, err
		}
		out = append(out, zoneSeal{Zone: snap.Zone, Digest: causal.Digest(seal.Digest)})
	}
	return out, nil
}

// transferRows is the prefix of an operation's snapshot rows.
func transferRows(operation string) string { return key(transferBucket, []byte(operation)) }

func putTransferSnapshot(tx *Tx, operation string, snap Snapshot) error {
	return tx.putJSON(transferRows(operation)+element(zoneBytes(snap.Zone)), snap)
}

// transferSnapshot is one zone's frozen snapshot; ErrNotReady when the
// operation has none at all.
func transferSnapshot(tx *Tx, operation string, zone tree.ZoneKey) (Snapshot, error) {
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
