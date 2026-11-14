package storage

import (
	"bytes"
	"encoding/json"

	"github.com/indexus/go-indexus-core/internal/protocol"
)

var (
	stageHeaderKey  = []byte("header")
	stageReplaysKey = []byte("replays")
)

type stageHeader struct {
	Source         string
	SnapshotDigest [32]byte
	SnapshotSeq    uint64
	Certified      *ZoneSeal
}

func stagedTable(transaction string, z protocol.ZoneKey) zoneTable {
	return zoneTable(key(stagingBucket, []byte(transaction), zoneBytes(z)))
}

// stagedZone is a staged copy and its header; ErrNotReady when there is none.
func stagedZone(tx *Tx, transaction string, z protocol.ZoneKey) (zoneTable, stageHeader, error) {
	t := stagedTable(transaction, z)
	var header stageHeader
	raw := tx.value(t.row(stageHeaderKey))
	if raw == nil {
		return t, header, ErrNotReady
	}
	return t, header, json.Unmarshal(raw, &header)
}

// Prepare atomically admits a batch, retaining existing mirror progress on retry.
func (s *Store) Prepare(transaction, source string, snapshots []Snapshot) (map[string]uint64, error) {
	progress := map[string]uint64{}
	err := s.update(func(tx *Tx) error {
		state, err := readCausal(tx)
		if err != nil {
			return err
		}
		if state.Moving != nil || tx.value(meta(coldDrainKey)) != nil {
			return ErrNotReady
		}
		// Reserve even an empty region in the same transaction as admission.
		if err := tx.put(key(stagingBucket, []byte(transaction)), nil); err != nil {
			return err
		}
		for _, snap := range snapshots {
			t, header, err := stagedZone(tx, transaction, snap.Zone)
			switch {
			case err == ErrNotReady:
				if err = stageSnapshot(tx, transaction, source, snap); err != nil {
					return err
				}
				progress[sealKey(snap.Zone)] = snap.Seq
			case err != nil:
				return err
			case header.Source != source:
				return ErrConflict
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

func stageSnapshot(tx *Tx, transaction, source string, snap Snapshot) error {
	seal, err := snap.Seal()
	if err != nil {
		return err
	}
	if transaction == "" || source == "" {
		return ErrConflict
	}
	t, old, err := stagedZone(tx, transaction, snap.Zone)
	if err == nil {
		if old.Source != source || old.SnapshotDigest != seal.Digest || old.SnapshotSeq != snap.Seq {
			return ErrConflict
		}
		return nil
	} else if err != ErrNotReady {
		return err
	}
	for _, r := range snap.Records {
		if err := t.putJSON(tx, recordPrefix, []byte(r.ID), r); err != nil {
			return err
		}
	}
	for _, op := range snap.Requests {
		if err := t.putJSON(tx, receiptPrefix, []byte(op.RequestID), op); err != nil {
			return err
		}
	}
	header := stageHeader{Source: source, SnapshotDigest: seal.Digest, SnapshotSeq: snap.Seq}
	if err := tx.putJSON(t.row(stageHeaderKey), header); err != nil {
		return err
	}
	return tx.put(t.row(sequenceKey), number(snap.Seq))
}

func (s *Store) Mirror(transaction string, z protocol.ZoneKey, mutations []Mutation) error {
	return s.MirrorBatch(transaction, []ZoneMutations{{Zone: z, Mutations: mutations}})
}

// MirrorBatch applies several zones' backlogs in one transaction. Each zone is
// checked exactly as by Mirror; a failure rolls back the whole batch.
func (s *Store) MirrorBatch(transaction string, batch []ZoneMutations) error {
	return s.update(func(tx *Tx) error {
		for _, part := range batch {
			if err := mirrorZone(tx, transaction, part.Zone, part.Mutations); err != nil {
				return err
			}
		}
		return s.checkCapacity(tx)
	})
}

func mirrorZone(tx *Tx, transaction string, z protocol.ZoneKey, mutations []Mutation) error {
	t, header, err := stagedZone(tx, transaction, z)
	if err != nil {
		return err
	}
	replays := t.row(stageReplaysKey)
	for _, m := range mutations {
		actual, err := recordZone(m.Record)
		if err != nil {
			return err
		}
		if actual != z {
			return ErrConflict
		}
		hash := digest(m)
		replay := replays + element(number(m.Seq))
		if m.Seq <= t.seq(tx) {
			if !bytes.Equal(tx.value(replay), hash[:]) {
				// A retry may overlap the initial snapshot, whose request
				// receipts are durable even though mirror hashes start at S+1.
				var op RequestReceipt
				raw := t.get(tx, receiptPrefix, []byte(m.RequestID))
				if m.Seq > header.SnapshotSeq || raw == nil || json.Unmarshal(raw, &op) != nil || op.RequestID != m.RequestID || op.Seq != m.Seq || op.Collection != z.Collection || op.Location != z.Location || op.Digest != digest(m.Record) {
					return ErrSequence
				}
			}
			continue
		}
		if header.Certified != nil || m.Seq != t.seq(tx)+1 {
			return ErrSequence
		}
		if m.RequestID == "" || t.get(tx, receiptPrefix, []byte(m.RequestID)) != nil {
			return ErrConflict
		}
		if err := t.putJSON(tx, receiptPrefix, []byte(m.RequestID), requestReceipt(m, digest(m.Record))); err != nil {
			return err
		}
		if err := t.putJSON(tx, recordPrefix, []byte(m.Record.ID), m.Record); err != nil {
			return err
		}
		if err := tx.put(t.row(sequenceKey), number(m.Seq)); err != nil {
			return err
		}
		if err := tx.put(replay, hash[:]); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) CertifyBatch(transaction, source string, seals []ZoneSeal) ([]Receipt, error) {
	receipts := make([]Receipt, 0, len(seals))
	err := s.update(func(tx *Tx) error {
		for _, seal := range seals {
			if err := certifyZone(tx, transaction, source, seal); err != nil {
				return err
			}
			receipts = append(receipts, Receipt{Source: source, Target: s.node, Seal: seal})
		}
		return s.checkCapacity(tx)
	})
	if err != nil {
		return nil, err
	}
	return receipts, nil
}

func certifyZone(tx *Tx, transaction, source string, seal ZoneSeal) error {
	t, header, err := stagedZone(tx, transaction, seal.Zone)
	if err != nil {
		return err
	}
	if header.Source != source {
		return ErrConflict
	}
	snap, err := stagedSnapshot(tx, t, seal.Zone)
	if err != nil {
		return err
	}
	actual, err := snap.Seal()
	if err != nil {
		return err
	}
	if actual != seal {
		return ErrSequence
	}
	header.Certified = &seal
	return tx.putJSON(t.row(stageHeaderKey), header)
}

func (s *Store) installReceipts(tx *Tx, operation string, receipts map[string]Receipt) error {
	for _, receipt := range receipts {
		if receipt.Target != s.node {
			continue
		}
		if err := s.installStagedZone(tx, operation, receipt); err != nil {
			return err
		}
	}
	return tx.drop(key(stagingBucket, []byte(operation)))
}

func (s *Store) installStagedZone(tx *Tx, operation string, receipt Receipt) error {
	zone := receipt.Seal.Zone
	staged, header, err := stagedZone(tx, operation, zone)
	if err != nil {
		return err
	}
	if header.Certified == nil || *header.Certified != receipt.Seal || header.Source != receipt.Source {
		return ErrNotReady
	}
	if receipt.Seal.Items < 0 {
		return ErrConflict
	}
	if err := s.rows.clear(tx, zone); err != nil {
		return err
	}
	if err := staged.each(tx, recordPrefix, "", func(_, raw []byte) error {
		var record Record
		err := json.Unmarshal(raw, &record)
		if err == nil {
			err = s.rows.put(tx, zone, record, raw)
		}
		return err
	}); err != nil {
		return err
	}
	dest := liveZone(zone)
	if err := staged.each(tx, receiptPrefix, "", func(k, v []byte) error {
		global := key(operationsBucket, k)
		if prior := tx.value(global); prior != nil && !bytes.Equal(prior, v) {
			return ErrConflict
		}
		if err := tx.put(global, v); err != nil {
			return err
		}
		return dest.put(tx, receiptPrefix, k, v, nil)
	}); err != nil {
		return err
	}
	return tx.put(dest.row(sequenceKey), number(receipt.Seal.Seq))
}
