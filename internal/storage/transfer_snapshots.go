package storage

import (
	"encoding/json"
	"errors"
	"sort"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
)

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
