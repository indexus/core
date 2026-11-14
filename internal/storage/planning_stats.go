package storage

import (
	"encoding/binary"
	"fmt"
	"math"

	"github.com/indexus/go-indexus-core/internal/protocol"
	bolt "go.etcd.io/bbolt"
)

// Planning counters are a derived index, not data or authority. Keeping them
// under meta excludes them from the existing user-data capacity accounting.
var planningStatsBucket = []byte("planning-stats-v1")

// ZonePlanningStats is advisory input to a planner. On bbolt, Bytes is the
// exact length of the canonical Records/Requests payload hashed by
// Snapshot.Seal, without sorting, hashing, or loading those payloads on every
// planning tick. On zonelog it counts the bytes its rows take there instead
// (records.size), read from the rows without their payloads.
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

// buildPlanningCounters derives encoded sizes from a zone's rows. live < 0
// counts the live rows; a certified install passes the seal's count.
func buildPlanningCounters(zone *bolt.Bucket, rows []*row, live int64) (planningCounters, error) {
	c := planningCounters{seq: sequence(zone)}
	for _, r := range rows {
		c.records++
		c.recordBytes += uint64(r.size)
		if live < 0 {
			m, err := r.metrics()
			if err != nil {
				return c, err
			}
			if !m.Deleted {
				c.live++
			}
		}
	}
	if live >= 0 {
		c.live = uint64(live)
	}
	if ops := zoneOperations(zone); ops != nil {
		if err := ops.ForEach(func(_, raw []byte) error {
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
	// A fresh bucket starts empty, even when GC left an old index entry.
	if newZone {
		return planningCounters{}, nil
	}
	c, ok, err := cachedPlanningCounters(tx, key, zone)
	if err != nil {
		return c, err
	}
	if !ok {
		return c, fmt.Errorf("%w: missing or stale planning counters for %q", ErrNotReady, key)
	}
	return c, nil
}

// PlanningStats reads one transaction's writable zones and their derived
// counters. It never caches a permission decision across transactions and never
// repairs missing indexes implicitly; writes and installs maintain them atomically.
func (s *Store) PlanningStats() ([]ZonePlanningStats, error) {
	var out []ZonePlanningStats
	err := s.walkPlanningStats(func() { out = nil }, func(row ZonePlanningStats) { out = append(out, row) }, nil)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// PlanningTotal is a monitoring projection, not an inventory or authority cache.
type PlanningTotal struct {
	Items              int64
	Collections, Zones int
}

// planningTotalsSnapshot retains only three advisory counters from an exact
// committed read version. It is never used to authorize data operations.
type planningTotalsSnapshot struct {
	txID   int
	totals PlanningTotal
}

// PlanningTotals returns one committed snapshot's counters without retaining
// zone rows. An unchanged Bolt transaction version reuses only those counters;
// any committed write or authority/fence change forces a fresh inventory gate.
func (s *Store) PlanningTotals() (PlanningTotal, error) {
	var out PlanningTotal
	var collections map[string]struct{}
	var version int
	cached := false
	err := s.walkPlanningStats(func() { out = PlanningTotal{}; collections = nil; cached = false }, func(row ZonePlanningStats) {
		out.Items += row.Items
		out.Zones++
		if collections == nil {
			collections = make(map[string]struct{})
		}
		collections[row.Zone.Collection] = struct{}{}
	}, func(tx *bolt.Tx) bool {
		version = tx.ID()
		if prior := s.planningTotalsCache.Load(); prior != nil && prior.txID == version {
			out = prior.totals
			cached = true
			return true
		}
		return false
	})
	if err != nil {
		return PlanningTotal{}, err
	}
	if !cached {
		out.Collections = len(collections)
		// Only publish a completed read transaction. A write, transfer, fence or
		// rollback cannot turn an uncommitted total into this version's cache.
		s.planningTotalsCache.Store(&planningTotalsSnapshot{txID: version, totals: out})
	}
	return out, nil
}

func (s *Store) walkPlanningStats(reset func(), visit func(ZonePlanningStats), cached func(*bolt.Tx) bool) error {
	return s.view(func(tx *bolt.Tx) error {
		reset()
		if cached != nil && cached(tx) {
			return nil
		}
		// Rows outside bbolt change without their counters (a bulk ingest
		// writes none): count them from the rows.
		want := rowsNone
		if s.lockRows {
			want = rowsMeta
		}
		return s.eachInventoryZone(tx, nil, 0, nil, want, func(z protocol.ZoneKey, zone *bolt.Bucket, rows []*row) error {
			key := zoneBytes(z)
			c, ok, err := planningCounters{}, true, error(nil)
			if s.lockRows {
				c, err = buildPlanningCounters(zone, rows, -1)
			} else {
				c, ok, err = cachedPlanningCounters(tx, key, zone)
			}
			if err != nil {
				return err
			}
			if !ok {
				return fmt.Errorf("%w: missing or stale planning counters for %q", ErrNotReady, key)
			}
			size, err := c.sealedBytes()
			if err != nil {
				return err
			}
			visit(ZonePlanningStats{Zone: z, Items: int64(c.live), Bytes: size})
			return nil
		})
	})
}
