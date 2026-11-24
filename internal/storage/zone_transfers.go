package storage

import (
	"bytes"
	"encoding/json"
	"fmt"
	"github.com/indexus/go-indexus-core/internal/tree"

	"github.com/indexus/go-indexus-core/internal/causal"
)

// Per-zone transfers under their own keys (XFER-KEYS-1,
// docs/protocol/transfer-state-keys.md). A ZoneTransfer is a fact between its
// source and its receiver (ZONE-GOSSIP-1); both persist it here, one row per
// (zone, operation), instead of in the knowledge document. That document was
// rewritten, hashed and revalidated by every batch of a split, with one entry
// per zone already moved. An activation still carries the transfer it cites
// into the knowledge, so any node can check its proof (ACT-1). Transfers a
// store wrote into its knowledge before this change stay there and are read
// as before.
var zoneTransfersBucket = []byte("zone-transfers")

func zoneTransfersRows(z tree.ZoneKey) string {
	return key(metaBucket, zoneTransfersBucket, zoneBytes(z))
}

func zoneTransferPath(z tree.ZoneKey, operation string) string {
	return zoneTransfersRows(z) + element([]byte(operation))
}

// putZoneTransfer records zt. One operation flips a zone once: another value
// for the same operation and zone is refused, as Authority.AddZoneTransfer
// refuses it.
func putZoneTransfer(tx *Tx, zt causal.ZoneTransfer) error {
	if zt.DataDigest == (causal.Digest{}) || zt.Operation == "" || zt.Zone.Collection == "" || zt.Zone.Location == "" || !zt.From.Valid() || !zt.To.Valid() || zt.To == zt.From {
		return fmt.Errorf("invalid ZoneTransfer op=%s zone=%s/%s: %w", zt.Operation, zt.Zone.Collection, zt.Zone.Location, causal.ErrConflict)
	}
	raw, err := json.Marshal(zt)
	if err != nil {
		return err
	}
	path := zoneTransferPath(zt.Zone, zt.Operation)
	if old := tx.value(path); old != nil {
		if bytes.Equal(old, raw) {
			return nil
		}
		return fmt.Errorf("ZoneTransfer seq/holder mismatch op=%s zone=%s/%s: %w", zt.Operation, zt.Zone.Collection, zt.Zone.Location, causal.ErrConflict)
	}
	return tx.put(path, raw)
}

// zoneTransfersOf are the transfers of z this disk holds, of every operation.
func zoneTransfersOf(tx *Tx, z tree.ZoneKey) ([]causal.ZoneTransfer, error) {
	var out []causal.ZoneTransfer
	var failed error
	err := tx.each(zoneTransfersRows(z), "", func(_ string, raw []byte) bool {
		var zt causal.ZoneTransfer
		if failed = json.Unmarshal(raw, &zt); failed != nil {
			return false
		}
		out = append(out, zt)
		return true
	})
	if err != nil {
		return nil, err
	}
	return out, failed
}

// zoneTransferOf is the transfer of z by operation: this disk's row, or the
// one an older build wrote into the knowledge.
func zoneTransferOf(tx *Tx, state CausalState, operation string, z tree.ZoneKey) (causal.ZoneTransfer, bool, error) {
	if raw := tx.value(zoneTransferPath(z, operation)); raw != nil {
		var zt causal.ZoneTransfer
		err := json.Unmarshal(raw, &zt)
		return zt, err == nil, err
	}
	for _, zt := range state.Delta.ZoneTransfers {
		if zt.Operation == operation && zt.Zone.Collection == z.Collection && zt.Zone.Location == z.Location {
			return zt, true, nil
		}
	}
	return causal.ZoneTransfer{}, false, nil
}

// openZoneTransfers are the transfers of z this disk holds for the
// operations of state still open, one point read each. A transfer of a
// finished operation overrides nothing: its region certificate consumed the
// grant.
func openZoneTransfers(tx *Tx, state CausalState, z tree.ZoneKey) ([]causal.ZoneTransfer, error) {
	var out []causal.ZoneTransfer
	for op, transfer := range state.Transfers {
		if transfer.Installed {
			continue
		}
		raw := tx.value(zoneTransferPath(z, op))
		if raw == nil {
			continue
		}
		var zt causal.ZoneTransfer
		if err := json.Unmarshal(raw, &zt); err != nil {
			return nil, err
		}
		out = append(out, zt)
	}
	return out, nil
}

// zoneHolder is HolderOfZone with the transfers this disk holds: the
// receiver of a zone that flipped while its grant is still unconsumed. With
// tx nil (no transfer in progress) it is HolderOfZone. It reads one row per
// transfer of state still open: a prefix scan per zone made every inventory
// walk, one call per zone, scan the store's index once per zone (REM-87).
func zoneHolder(tx *Tx, state CausalState, replica *causal.TopologyReplica, z tree.ZoneKey) (causal.Holder, causal.Token, error) {
	holder, token, err := replica.HolderOfZone(z)
	if err != nil || tx == nil {
		return holder, token, err
	}
	grant, err := replica.Grant(token)
	if err != nil {
		return holder, token, err
	}
	if holder != grant.Holder {
		return holder, token, nil // a transfer in the knowledge already overrides
	}
	zts, err := openZoneTransfers(tx, state, z)
	if err != nil {
		return holder, token, err
	}
	for _, zt := range zts {
		if zt.From.VNode == grant.Holder.VNode && zt.From.Storage == grant.Holder.Storage && (zt.Parent == (causal.Token{}) || zt.Parent == token) && !replica.OperationClosed(zt.Operation) {
			return zt.To, token, nil
		}
	}
	return holder, token, nil
}

// withCitedZoneTransfers adds to delta the local rows its activations cite:
// a vnode activated by a zone it received publishes that transfer with the
// record, so any node can check the proof (ACT-1). A remote activation
// arrives with its transfer and has no local row.
func withCitedZoneTransfers(tx *Tx, delta causal.TopologyDelta) ([]causal.ZoneTransfer, error) {
	out := delta.ZoneTransfers
	for _, a := range delta.Activations {
		for _, zone := range a.ZoneProof {
			rows, err := zoneTransfersOf(tx, zone)
			if err != nil {
				return nil, err
			}
			for _, zt := range rows {
				if zt.To == a.Holder {
					out = append(out, zt)
				}
			}
		}
	}
	return out, nil
}

// ZoneHolder resolves the holder to forward a write of z to, with the
// transfers this disk holds. It does not establish that the named host
// installed its bytes or can acknowledge writes.
func (s *Store) ZoneHolder(z tree.ZoneKey) (causal.Holder, error) {
	return read(s, func(tx *Tx) (causal.Holder, error) {
		cached, err := s.causalSnapshot(tx)
		if err != nil {
			return causal.Holder{}, err
		}
		holder, _, err := zoneHolder(tx, cached.state, cached.replica, z)
		return holder, err
	})
}

// ZoneTransfers are the transfers of z this disk holds.
func (s *Store) ZoneTransfers(z tree.ZoneKey) ([]causal.ZoneTransfer, error) {
	return read(s, func(tx *Tx) ([]causal.ZoneTransfer, error) { return zoneTransfersOf(tx, z) })
}
