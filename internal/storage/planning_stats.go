package storage

import (
	"github.com/indexus/go-indexus-core/internal/protocol"
	bolt "go.etcd.io/bbolt"
)

// ZonePlanningStats is advisory input to a planner: a zone's live records
// and the bytes its rows and receipts take, read without the payloads.
type ZonePlanningStats struct {
	Zone  protocol.ZoneKey
	Items int64
	Bytes int64
}

// zoneBytesOf counts a zone the way Snapshot.Seal encodes it: its rows,
// then its receipts.
func zoneBytesOf(zone *bolt.Bucket, rows []*row) (items, size int64, err error) {
	arrays := func(n, bytes int64) int64 {
		if n == 0 {
			return 4 // Seal copies into a nil slice: JSON null, not [].
		}
		return bytes + n - 1 + 2
	}
	var records, recordBytes, requests, requestBytes int64
	for _, r := range rows {
		records++
		recordBytes += int64(r.size)
		if r.record != nil && !r.record.Deleted {
			items++
		}
	}
	if ops := zoneOperations(zone); ops != nil {
		err = ops.ForEach(func(_, raw []byte) error {
			requests++
			requestBytes += int64(len(raw))
			return nil
		})
	}
	return items, int64(len(`{"Records":,"Requests":}`)) + arrays(records, recordBytes) + arrays(requests, requestBytes), err
}

// PlanningStats reads one transaction's zones and counts them from their rows.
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
		return s.eachInventoryZone(tx, nil, 0, nil, rowsMeta, func(z protocol.ZoneKey, zone *bolt.Bucket, rows []*row) error {
			items, size, err := zoneBytesOf(zone, rows)
			if err == nil {
				visit(ZonePlanningStats{Zone: z, Items: items, Bytes: size})
			}
			return err
		})
	})
}
