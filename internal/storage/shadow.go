package storage

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
)

const shadowPrefix = "shadow:"

// ZoneSeq pairs a zone key with its durable sequence number.
type ZoneSeq struct {
	Zone protocol.ZoneKey
	Seq  uint64
}

// shadowSession names the staging session holding shadow copies from owner's
// storage ID (convergent-replication-wiring.md §2).
func shadowSession(owner string) string { return shadowPrefix + owner }

func isShadow(session string) bool { return strings.HasPrefix(session, shadowPrefix) }

// OwnedSeqs returns the durable sequence number of every non-empty zone this
// disk currently owns.
func (s *Store) OwnedSeqs() ([]ZoneSeq, error) {
	var out []ZoneSeq
	err := s.view(func(tx *Tx) error {
		state, err := readCausal(tx)
		if err != nil {
			return err
		}
		replica, err := state.Replica()
		if err != nil {
			return err
		}
		return s.eachInventoryZone(context.Background(), tx, nil, 0, nil, rowsMeta, func(z protocol.ZoneKey, _ []*row) error {
			holder, _, err := zoneHolder(tx, state, replica, z)
			if err != nil {
				return err
			}
			if holder.VNode != s.node {
				return nil
			}
			if seq := liveZone(z).seq(tx); seq > 0 {
				out = append(out, ZoneSeq{Zone: z, Seq: seq})
			}
			return nil
		})
	})
	return out, err
}

func (s *Store) validShadowOwner(owner causal.Holder) (string, error) {
	if !owner.Valid() || owner.Storage == "" || owner.VNode == s.node {
		return "", ErrConflict
	}
	id, err := s.Identity()
	if err != nil {
		return "", err
	}
	if owner.Storage == id {
		return "", ErrConflict
	}
	return shadowSession(owner.Storage), nil
}

// PreloadShadow stages initial zone snapshots from owner without requiring an
// authority transfer certificate. It refuses zones owned by this disk and
// preserves any existing mirror progress for already-staged zones.
func (s *Store) PreloadShadow(owner causal.Holder, snapshots []Snapshot) (map[string]uint64, error) {
	txName, err := s.validShadowOwner(owner)
	if err != nil {
		return nil, err
	}
	progress := make(map[string]uint64, len(snapshots))
	err = s.updateCausal(func(tx *Tx, state CausalState) error {
		if receiverClosed(tx, state) {
			return ErrNotReady
		}
		replica, err := state.Replica()
		if err != nil {
			return err
		}
		if err := tx.put(stagingRows(txName), nil); err != nil {
			return err
		}
		for _, snap := range snapshots {
			holder, _, err := zoneHolder(tx, state, replica, snap.Zone)
			if err != nil {
				return err
			}
			if holder.VNode == s.node {
				return ErrConflict
			}
			t, staged, err := stageOnce(tx, txName, owner.Storage, snap)
			switch {
			case err != nil:
				return err
			case staged:
				progress[sealKey(snap.Zone)] = snap.Seq
			default:
				progress[sealKey(snap.Zone)] = t.seq(tx)
			}
		}
		return s.checkCapacity(tx)
	})
	if err != nil {
		return nil, err
	}
	return progress, nil
}

// MirrorShadow appends contiguous ordered mutations from owner into its shadow
// session.
func (s *Store) MirrorShadow(owner causal.Holder, batch []ZoneMutations) error {
	txName, err := s.validShadowOwner(owner)
	if err != nil {
		return err
	}
	return s.updateCausal(func(tx *Tx, state CausalState) error {
		replica, err := state.Replica()
		if err != nil {
			return err
		}
		for _, part := range batch {
			holder, _, err := zoneHolder(tx, state, replica, part.Zone)
			if err != nil {
				return err
			}
			if holder.VNode == s.node {
				return ErrConflict
			}
			if err := mirrorZone(tx, txName, part.Zone, part.Mutations); err != nil {
				return err
			}
		}
		return s.checkCapacity(tx)
	})
}

// ShadowSeqs returns the durable staged sequence of each requested zone held
// in owner's shadow session. Zones not staged are omitted.
func (s *Store) ShadowSeqs(owner causal.Holder, zones []protocol.ZoneKey) (map[string]uint64, error) {
	txName, err := s.validShadowOwner(owner)
	if err != nil {
		return nil, err
	}
	out := make(map[string]uint64, len(zones))
	err = s.view(func(tx *Tx) error {
		for _, z := range zones {
			t, header, err := stagedZone(tx, txName, z)
			if err == ErrNotReady {
				continue
			}
			if err != nil {
				return err
			}
			if header.Source == owner.Storage {
				out[sealKey(z)] = t.seq(tx)
			}
		}
		return nil
	})
	return out, err
}

// ShadowSeq returns the durable staged sequence of one zone in owner's shadow
// session.
func (s *Store) ShadowSeq(owner causal.Holder, z protocol.ZoneKey) (uint64, bool, error) {
	txName, err := s.validShadowOwner(owner)
	if err != nil {
		return 0, false, err
	}
	var seq uint64
	var ok bool
	err = s.view(func(tx *Tx) error {
		t, header, err := stagedZone(tx, txName, z)
		if err == ErrNotReady {
			return nil
		}
		if err != nil {
			return err
		}
		if header.Source == owner.Storage {
			seq = t.seq(tx)
			ok = true
		}
		return nil
	})
	return seq, ok, err
}

// ShadowProgress returns the durable staged sequence of every zone currently
// held in owner's shadow session.
func (s *Store) ShadowProgress(owner causal.Holder) (map[string]uint64, error) {
	txName, err := s.validShadowOwner(owner)
	if err != nil {
		return nil, err
	}
	prefix := stagingRows(txName)
	progress := map[string]uint64{}
	headerSuffix := element(stageHeaderKey)
	seqSuffix := element(sequenceKey)
	err = s.view(func(tx *Tx) error {
		return tx.each(prefix, "", func(path string, raw []byte) bool {
			if !strings.HasSuffix(path, headerSuffix) {
				return true
			}
			var header stageHeader
			if json.Unmarshal(raw, &header) != nil || header.Source != owner.Storage {
				return true
			}
			tablePrefix := strings.TrimSuffix(path, headerSuffix)
			zoneElem := strings.TrimPrefix(tablePrefix, prefix)
			progress[string(unescape(zoneElem))] = tx.number8(tablePrefix + seqSuffix)
			return true
		})
	})
	return progress, err
}

// DropShadow removes shadow state for the listed zones of owner, or the whole
// shadow session when zones is empty.
func (s *Store) DropShadow(owner causal.Holder, zones []protocol.ZoneKey) error {
	txName, err := s.validShadowOwner(owner)
	if err != nil {
		return err
	}
	return s.update(func(tx *Tx) error {
		if len(zones) == 0 {
			return tx.drop(stagingRows(txName))
		}
		for _, z := range zones {
			if err := tx.drop(string(stagedTable(txName, z))); err != nil {
				return err
			}
		}
		return nil
	})
}
