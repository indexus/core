package storage

import (
	"bytes"
	"errors"

	"github.com/indexus/go-indexus-core/internal/protocol"
	bolt "go.etcd.io/bbolt"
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

func readStageHeader(zone *bolt.Bucket) (stageHeader, error) {
	var header stageHeader
	err := readJSON(zone, stageHeaderKey, &header)
	return header, err
}

// Prepare atomically admits a batch, retaining existing mirror progress on retry.
func (s *Store) Prepare(transaction, source string, snapshots []Snapshot) (map[string]uint64, error) {
	progress := map[string]uint64{}
	err := s.update(func(tx *bolt.Tx) error {
		state, err := readCausal(tx)
		if err != nil {
			return err
		}
		if state.Moving != nil || tx.Bucket(metaBucket).Get(coldDrainKey) != nil {
			return ErrNotReady
		}
		// Reserve even an empty region in the same transaction as admission.
		if _, err := tx.Bucket(stagingBucket).CreateBucketIfNotExists([]byte(transaction)); err != nil {
			return err
		}
		for _, snap := range snapshots {
			b, err := stagedZone(tx, transaction, snap.Zone)
			if errors.Is(err, ErrNotReady) {
				if err = stageSnapshot(tx, transaction, source, snap); err != nil {
					return err
				}
				progress[sealKey(snap.Zone)] = snap.Seq
			} else if err != nil {
				return err
			} else {
				header, err := readStageHeader(b)
				if err != nil {
					return err
				}
				if header.Source != source {
					return ErrConflict
				}
				progress[sealKey(snap.Zone)] = sequence(b)
			}
		}
		return s.checkCapacity(tx)
	})
	if err != nil {
		return nil, err
	}
	return progress, nil
}

func stageSnapshot(tx *bolt.Tx, transaction, source string, snap Snapshot) error {
	seal, err := snap.Seal()
	if err != nil {
		return err
	}
	if transaction == "" || source == "" {
		return ErrConflict
	}
	session, err := tx.Bucket(stagingBucket).CreateBucketIfNotExists([]byte(transaction))
	if err != nil {
		return err
	}
	z, err := zoneBucket(session, snap.Zone)
	if err != nil {
		return err
	}
	expected := stageHeader{Source: source, SnapshotDigest: seal.Digest, SnapshotSeq: snap.Seq}
	if z.Get(stageHeaderKey) != nil {
		old, err := readStageHeader(z)
		if err != nil {
			return err
		}
		if old.Source != source || old.SnapshotDigest != seal.Digest || old.SnapshotSeq != snap.Seq {
			return ErrConflict
		}
		return nil
	}
	for _, r := range snap.Records {
		if err := putJSON(zoneRecords(z), []byte(r.ID), r); err != nil {
			return err
		}
	}
	ops := zoneOperations(z)
	for _, op := range snap.Requests {
		if err := putJSON(ops, []byte(op.RequestID), op); err != nil {
			return err
		}
	}
	if _, err := z.CreateBucketIfNotExists(stageReplaysKey); err != nil {
		return err
	}
	if err := putJSON(z, stageHeaderKey, expected); err != nil {
		return err
	}
	if err := z.Put(sequenceKey, number(snap.Seq)); err != nil {
		return err
	}
	return nil
}

func stagedZone(tx *bolt.Tx, transaction string, z protocol.ZoneKey) (*bolt.Bucket, error) {
	session := tx.Bucket(stagingBucket).Bucket([]byte(transaction))
	if session == nil {
		return nil, ErrNotReady
	}
	b := session.Bucket(zoneBytes(z))
	if b == nil {
		return nil, ErrNotReady
	}
	return b, nil
}
func (s *Store) Mirror(transaction string, z protocol.ZoneKey, mutations []Mutation) error {
	return s.MirrorBatch(transaction, []ZoneMutations{{Zone: z, Mutations: mutations}})
}

// MirrorBatch applies several zones' backlogs in one transaction. Each zone is
// checked exactly as by Mirror; a failure rolls back the whole batch.
func (s *Store) MirrorBatch(transaction string, batch []ZoneMutations) error {
	return s.update(func(tx *bolt.Tx) error {
		for _, part := range batch {
			if err := mirrorZone(tx, transaction, part.Zone, part.Mutations); err != nil {
				return err
			}
		}
		return s.checkCapacity(tx)
	})
}

func mirrorZone(tx *bolt.Tx, transaction string, z protocol.ZoneKey, mutations []Mutation) error {
	{
		b, err := stagedZone(tx, transaction, z)
		if err != nil {
			return err
		}
		header, err := readStageHeader(b)
		if err != nil {
			return err
		}
		for _, m := range mutations {
			actual, err := recordZone(m.Record)
			if err != nil {
				return err
			}
			if actual != z {
				return ErrConflict
			}
			hash := digest(m)
			replays := b.Bucket(stageReplaysKey)
			if m.Seq <= sequence(b) {
				if !bytes.Equal(replays.Get(number(m.Seq)), hash[:]) {
					// A retry may overlap the initial snapshot, whose request
					// receipts are durable even though mirror hashes start at S+1.
					var op RequestReceipt
					if m.Seq > header.SnapshotSeq || readJSON(zoneOperations(b), []byte(m.RequestID), &op) != nil || op.RequestID != m.RequestID || op.Seq != m.Seq || op.Collection != z.Collection || op.Location != z.Location || op.Digest != digest(m.Record) {
						return ErrSequence
					}
				}
				continue
			}
			if header.Certified != nil || m.Seq != sequence(b)+1 {
				return ErrSequence
			}
			ops := zoneOperations(b)
			if raw := ops.Get([]byte(m.RequestID)); raw != nil {
				return ErrConflict
			}
			if m.RequestID == "" {
				return ErrConflict
			}
			if err := putJSON(ops, []byte(m.RequestID), requestReceipt(m, digest(m.Record))); err != nil {
				return err
			}
			if err := applyRecord(b, m); err != nil {
				return err
			}
			if err := replays.Put(number(m.Seq), hash[:]); err != nil {
				return err
			}
		}
		return nil
	}
}
func (s *Store) Certify(transaction, source string, seal ZoneSeal) (Receipt, error) {
	receipts, err := s.CertifyBatch(transaction, source, []ZoneSeal{seal})
	if err != nil {
		return Receipt{}, err
	}
	return receipts[0], nil
}

func (s *Store) CertifyBatch(transaction, source string, seals []ZoneSeal) ([]Receipt, error) {
	receipts := make([]Receipt, 0, len(seals))
	err := s.update(func(tx *bolt.Tx) error {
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

func certifyZone(tx *bolt.Tx, transaction, source string, seal ZoneSeal) error {
	b, err := stagedZone(tx, transaction, seal.Zone)
	if err != nil {
		return err
	}
	header, err := readStageHeader(b)
	if err != nil {
		return err
	}
	if header.Source != source {
		return ErrConflict
	}
	snap, err := snapshot(b, seal.Zone, true)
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
	if err := putJSON(b, stageHeaderKey, header); err != nil {
		return err
	}
	return nil
}

func applyRecord(b *bolt.Bucket, m Mutation) error {
	if err := putJSON(zoneRecords(b), []byte(m.Record.ID), m.Record); err != nil {
		return err
	}
	return b.Put(sequenceKey, number(m.Seq))
}

func (s *Store) installReceipts(tx *bolt.Tx, operation string, receipts map[string]Receipt) error {
	for _, receipt := range receipts {
		if receipt.Target != s.node {
			continue
		}
		if err := s.installStagedZone(tx, operation, receipt); err != nil {
			return err
		}
	}
	stages := tx.Bucket(stagingBucket)
	if stages.Bucket([]byte(operation)) != nil {
		return stages.DeleteBucket([]byte(operation))
	}
	return nil
}

func (s *Store) installStagedZone(tx *bolt.Tx, operation string, receipt Receipt) error {
	live := tx.Bucket(liveBucket)
	staged, err := stagedZone(tx, operation, receipt.Seal.Zone)
	if err != nil {
		return err
	}
	header, err := readStageHeader(staged)
	if err != nil {
		return err
	}
	if header.Certified == nil || *header.Certified != receipt.Seal || header.Source != receipt.Source {
		return ErrNotReady
	}
	dest, err := zoneBucket(live, receipt.Seal.Zone)
	if err != nil {
		return err
	}
	zone := receipt.Seal.Zone
	if receipt.Seal.Items < 0 {
		return ErrConflict
	}
	if err := s.rows.clear(tx, zone); err != nil {
		return err
	}
	if err := boltZoneRows(staged, "", func(r *row) (bool, error) {
		record, err := r.decode()
		if err == nil {
			err = s.rows.put(tx, zone, record, r.raw)
		}
		return err == nil, err
	}); err != nil {
		return err
	}
	ops := zoneOperations(dest)
	if err := zoneOperations(staged).ForEach(func(k, v []byte) error {
		global := tx.Bucket(operationsBucket)
		if prior := global.Get(k); prior != nil && !bytes.Equal(prior, v) {
			return ErrConflict
		}
		if err := global.Put(k, v); err != nil {
			return err
		}
		return ops.Put(k, v)
	}); err != nil {
		return err
	}
	if err := dest.Put(sequenceKey, number(receipt.Seal.Seq)); err != nil {
		return err
	}
	if s.lockRows {
		return nil // no planning counters outside bbolt
	}
	rows, err := rowsOf(s.rows, tx, zone, false)
	if err != nil {
		return err
	}
	planning, err := buildPlanningCounters(dest, rows, receipt.Seal.Items)
	if err != nil {
		return err
	}
	return putPlanningCounters(tx, zoneBytes(zone), planning)
}
