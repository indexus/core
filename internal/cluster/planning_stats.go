package cluster

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"

	"github.com/indexus/go-indexus-core/internal/protocol"
	bolt "go.etcd.io/bbolt"
)

// Planning counters are a derived index, not data or authority. Keeping them
// under meta excludes them from the existing user-data capacity accounting.
var planningStatsBucket = []byte("planning-stats-v1")

// ZonePlanningStats is advisory input to a planner. Bytes is the exact length
// of the canonical Records/Requests payload hashed by DataSnapshot.Seal, without
// sorting, hashing, or loading those payloads on every planning tick.
type ZonePlanningStats struct {
	Zone  protocol.ZoneKey
	Items int64
	Bytes int64
}

type planningCounters struct {
	seq, records, live, recordBytes, requests, requestBytes uint64
}

const planningCountersSize = 6 * 8

func (c planningCounters) marshal() []byte {
	var raw [planningCountersSize]byte
	for i, value := range [...]uint64{c.seq, c.records, c.live, c.recordBytes, c.requests, c.requestBytes} {
		binary.BigEndian.PutUint64(raw[i*8:], value)
	}
	return raw[:]
}

func (c planningCounters) sealedBytes() (int64, error) {
	arrayBytes := func(count, size uint64) uint64 {
		if count == 0 {
			return 4 // Seal copies into a nil slice: JSON null, not [].
		}
		return size + (count - 1) + 2
	}
	if c.live > c.records || c.recordBytes > math.MaxInt64 || c.requestBytes > math.MaxInt64 || c.records > math.MaxInt64 || c.requests > math.MaxInt64 || (c.records == 0 && c.recordBytes != 0) || (c.requests == 0 && c.requestBytes != 0) {
		return 0, fmt.Errorf("invalid planning counters")
	}
	size := uint64(len(`{"Records":,"Requests":}`))
	for _, part := range [...]uint64{arrayBytes(c.records, c.recordBytes), arrayBytes(c.requests, c.requestBytes)} {
		if part > math.MaxInt64-size {
			return 0, fmt.Errorf("planning counters overflow")
		}
		size += part
	}
	return int64(size), nil
}

func replacePlanningBytes(total uint64, old, next []byte) (uint64, error) {
	if total < uint64(len(old)) || total-uint64(len(old)) > math.MaxInt64-uint64(len(next)) {
		return 0, fmt.Errorf("invalid planning byte count")
	}
	return total - uint64(len(old)) + uint64(len(next)), nil
}

func (c *planningCounters) replaceRecord(old []byte, previous *Record, raw []byte, next Record) error {
	var err error
	c.recordBytes, err = replacePlanningBytes(c.recordBytes, old, raw)
	if err != nil {
		return err
	}
	if previous == nil {
		c.records++
	} else if !previous.Deleted {
		if c.live == 0 {
			return fmt.Errorf("invalid planning live count")
		}
		c.live--
	}
	if !next.Deleted {
		c.live++
	}
	return nil
}

func (c *planningCounters) replaceRequest(old, raw []byte) error {
	var err error
	c.requestBytes, err = replacePlanningBytes(c.requestBytes, old, raw)
	if old == nil {
		c.requests++
	}
	return err
}

func cachedPlanningCounters(tx *bolt.Tx, key []byte, zone *bolt.Bucket) (planningCounters, bool, error) {
	var c planningCounters
	index := tx.Bucket(metaBucket).Bucket(planningStatsBucket)
	if index == nil || index.Get(key) == nil {
		return c, false, nil
	}
	raw := index.Get(key)
	if len(raw) != planningCountersSize {
		return c, false, fmt.Errorf("invalid planning counters for %q", key)
	}
	values := []*uint64{&c.seq, &c.records, &c.live, &c.recordBytes, &c.requests, &c.requestBytes}
	for i, value := range values {
		*value = binary.BigEndian.Uint64(raw[i*8:])
	}
	if _, err := c.sealedBytes(); err != nil {
		return c, false, err
	}
	return c, c.seq == sequence(zone), nil
}

// buildPlanningCounters scans only when bootstrapping an index or installing a
// complete zone. Inputs stored by the data path are canonical JSON. Sorting
// changes order, not total encoded length. A certified install can reuse its
// validated live count rather than decode every record again.
func buildPlanningCounters(zone *bolt.Bucket, certifiedItems *int64) (planningCounters, error) {
	c := planningCounters{seq: sequence(zone)}
	if err := zone.Bucket(recordsBucket).ForEach(func(_, raw []byte) error {
		if raw == nil {
			return fmt.Errorf("invalid record bucket")
		}
		c.records++
		c.recordBytes += uint64(len(raw))
		if certifiedItems == nil {
			var record Record
			if err := json.Unmarshal(raw, &record); err != nil {
				return err
			}
			if !record.Deleted {
				c.live++
			}
		}
		return nil
	}); err != nil {
		return c, err
	}
	if certifiedItems != nil {
		if *certifiedItems < 0 {
			return c, ErrConflict
		}
		c.live = uint64(*certifiedItems)
	}
	if operations := zone.Bucket(operationsBucket); operations != nil {
		if err := operations.ForEach(func(_, raw []byte) error {
			if raw == nil {
				return fmt.Errorf("invalid operation bucket")
			}
			c.requests++
			c.requestBytes += uint64(len(raw))
			return nil
		}); err != nil {
			return c, err
		}
	}
	_, err := c.sealedBytes()
	return c, err
}

func putPlanningCounters(tx *bolt.Tx, key []byte, c planningCounters) error {
	if _, err := c.sealedBytes(); err != nil {
		return err
	}
	index, err := tx.Bucket(metaBucket).CreateBucketIfNotExists(planningStatsBucket)
	if err != nil {
		return err
	}
	return index.Put(key, c.marshal())
}

func planningCountersForApply(tx *bolt.Tx, key []byte, zone *bolt.Bucket, newZone bool) (planningCounters, error) {
	// GC may have removed a live bucket while its derived index entry remains.
	// A newly materialized zone always starts from its own content.
	if !newZone {
		c, ok, err := cachedPlanningCounters(tx, key, zone)
		if err != nil || ok {
			return c, err
		}
	}
	return buildPlanningCounters(zone, nil)
}

// PlanningStats reads one transaction's writable zones and their derived
// counters. It never caches a permission decision across transactions. A
// pre-index database is repaired once, inside a writer transaction, then read
// again so no stale authority or sequence can escape the initialization gap.
func (s *DataStore) PlanningStats() ([]ZonePlanningStats, error) {
	var out []ZonePlanningStats
	var missing [][]byte
	read := func(tx *bolt.Tx) error {
		out, missing = nil, nil
		return s.eachInventoryZone(tx, nil, 0, nil, func(z protocol.ZoneKey, zone *bolt.Bucket) error {
			key := zoneBytes(z)
			c, ok, err := cachedPlanningCounters(tx, key, zone)
			if err != nil {
				return err
			}
			if !ok {
				missing = append(missing, key)
				return nil
			}
			size, err := c.sealedBytes()
			if err != nil {
				return err
			}
			out = append(out, ZonePlanningStats{Zone: z, Items: int64(c.live), Bytes: size})
			return nil
		})
	}
	if err := s.db.View(read); err != nil {
		return nil, err
	}
	if len(missing) == 0 {
		return out, nil
	}
	if err := s.db.Update(func(tx *bolt.Tx) error {
		for _, key := range missing {
			zone := tx.Bucket(liveBucket).Bucket(key)
			if zone == nil {
				continue
			}
			if _, ok, err := cachedPlanningCounters(tx, key, zone); err != nil {
				return err
			} else if ok {
				continue
			}
			c, err := buildPlanningCounters(zone, nil)
			if err != nil {
				return err
			}
			if err := putPlanningCounters(tx, key, c); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}
	if err := s.db.View(read); err != nil {
		return nil, err
	}
	// New writes install their counters atomically. A missing entry here can
	// only be a new zone installed by an older/direct path; do not return a
	// partial result that a caller could mistake for the full writable set.
	if len(missing) != 0 {
		return nil, fmt.Errorf("%w: planning statistics changed during initialization", ErrNotReady)
	}
	return out, nil
}
