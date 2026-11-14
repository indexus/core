package storage

import (
	"bytes"
	"encoding/json"
	"fmt"

	bolt "go.etcd.io/bbolt"
)

var localSeedSealed = []byte("local-seed-sealed")

// SeedLocalRecords builds a new, offline local dataset in atomic batches.
// It is not a client write: no client ACKs or retry receipts are fabricated.
// Existing different rows, any mutation history and sealed seeds are refused.
// Normal mutation writes and handoffs retain their existing durable path.
func (s *Store) SeedLocalRecords(records []Record) error {
	return s.update(func(tx *bolt.Tx) error {
		meta := tx.Bucket(metaBucket)
		if meta.Get(localSeedSealed) != nil {
			return fmt.Errorf("local seed already sealed")
		}
		if k, _ := tx.Bucket(historyBucket).Cursor().First(); k != nil {
			return fmt.Errorf("cannot seed a node with mutation history")
		}
		if k, _ := tx.Bucket(operationsBucket).Cursor().First(); k != nil {
			return fmt.Errorf("cannot seed a node with retry receipts")
		}
		usage, err := s.storedDataUsage(tx)
		if err != nil {
			return err
		}
		live := tx.Bucket(liveBucket)
		for _, r := range records {
			z, err := recordZone(r)
			if err != nil {
				return err
			}
			if err = s.causalWritable(tx, z); err != nil {
				return err
			}
			raw, err := json.Marshal(r)
			if err != nil {
				return err
			}
			key := zoneBytes(z)
			fresh := live.Bucket(key) == nil
			zone, err := zoneBucket(live, z)
			if err != nil {
				return err
			}
			prior, err := s.rows.get(tx, z, r.ID)
			if err != nil {
				return err
			}
			if prior != nil {
				old, err := prior.json()
				if err != nil {
					return err
				}
				if !bytes.Equal(old, raw) {
					return ErrConflict
				}
				continue
			}
			if fresh {
				usage.Owned += int64(len(key))
			}
			size, err := s.rows.size(r, raw)
			if err != nil {
				return err
			}
			usage.Owned += rowDelta(len(r.ID), -1, size)
			if err = s.rows.put(tx, z, r, raw); err != nil {
				return err
			}
			seq := sequence(zone) + 1
			usage.Owned += entryDelta(zone, sequenceKey, number(seq))
			if err = zone.Put(sequenceKey, number(seq)); err != nil {
				return err
			}
			if !s.lockRows {
				counters, err := planningCountersForApply(tx, key, zone, fresh)
				if err == nil {
					err = counters.replaceRecord(nil, nil, raw, r)
				}
				counters.seq = seq
				if err == nil {
					err = putPlanningCounters(tx, key, counters)
				}
				if err != nil {
					return err
				}
			}
			if fresh {
				if err = s.noteMigrationZone(tx, z); err != nil {
					return err
				}
			}
		}
		if usage.PhysicalLoad() > s.capacity {
			return ErrDataCapacity
		}
		return putJSON(meta, usageKey, usage)
	})
}
func (s *Store) SealLocalSeed() error {
	return s.update(func(tx *bolt.Tx) error { return tx.Bucket(metaBucket).Put(localSeedSealed, []byte{1}) })
}
