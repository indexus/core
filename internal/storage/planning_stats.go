package storage

import (
	"context"
	"errors"

	"github.com/indexus/go-indexus-core/internal/protocol"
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
func zoneBytesOf(tx *Tx, zone zoneTable, rows []*row) (items, size int64, err error) {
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
	err = zone.each(tx, receiptPrefix, "", func(_, raw []byte) error {
		requests++
		requestBytes += int64(len(raw))
		return nil
	})
	return items, int64(len(`{"Records":,"Requests":}`)) + arrays(records, recordBytes) + arrays(requests, requestBytes), err
}

// PlanningStats reads advisory per-zone counts and sizes, a page of zones at a
// time so concurrent commits do not stall on rowsMu during large scans.
func (s *Store) PlanningStats() ([]ZonePlanningStats, error) {
	var out []ZonePlanningStats
	var from *protocol.ZoneKey
	for {
		done := false
		err := s.view(func(tx *Tx) error {
			n := 0
			err := s.eachInventoryZoneFrom(context.Background(), tx, nil, from, 0, nil, rowsMeta, func(z protocol.ZoneKey, rows []*row) error {
				if from != nil && z.Collection == from.Collection && z.Location == from.Location {
					return nil // counted on the page before
				}
				if n == planningPage {
					return errPlanningPage
				}
				items, size, e := zoneBytesOf(tx, liveZone(z), rows)
				if e != nil {
					return e
				}
				out = append(out, ZonePlanningStats{Zone: z, Items: items, Bytes: size})
				n++
				zone := z
				from = &zone
				return nil
			})
			if errors.Is(err, errPlanningPage) {
				return nil
			}
			done = err == nil
			return err
		})
		if err != nil {
			return nil, err
		}
		if done {
			return out, nil
		}
		if planningPaged != nil {
			planningPaged()
		}
	}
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

// planningPage bounds the zones one read of PlanningTotals visits. A read
// holds rowsMu and every commit waits for it: a count of the whole store in
// one read held writes for up to a second on AWS (16 nodes, 16 000 writes/s,
// REM-83), while MeasureItems recounts every 30 s under load. Pages let the
// commits in between.
var planningPage = 1024

// planningPaged, when set, runs between two pages (tests).
var planningPaged func()

var errPlanningPage = errors.New("planning page full")

// PlanningTotals counts the zones and live items a page of zones at a time.
// When no commit lands between the first and the last page, the counters are
// those of one committed version and are kept for it: an unchanged version
// reuses them. Under writes they are advisory, as their callers expect.
func (s *Store) PlanningTotals() (PlanningTotal, error) {
	var out PlanningTotal
	collections := map[string]struct{}{}
	var from *protocol.ZoneKey
	first, last := -1, -1
	for {
		done, cached := false, false
		err := s.view(func(tx *Tx) error {
			last = tx.ID()
			if first < 0 {
				first = last
				if prior := s.planningTotalsCache.Load(); prior != nil && prior.txID == first {
					out, done, cached = prior.totals, true, true
					return nil
				}
			}
			n := 0
			err := s.eachInventoryZoneFrom(context.Background(), tx, nil, from, 0, nil, rowsMeta, func(z protocol.ZoneKey, rows []*row) error {
				if from != nil && z.Collection == from.Collection && z.Location == from.Location {
					return nil // counted on the page before
				}
				if n == planningPage {
					return errPlanningPage
				}
				for _, r := range rows {
					if r.record != nil && !r.record.Deleted {
						out.Items++
					}
				}
				out.Zones++
				collections[z.Collection] = struct{}{}
				n++
				zone := z
				from = &zone
				return nil
			})
			if errors.Is(err, errPlanningPage) {
				return nil
			}
			done = err == nil
			return err
		})
		if err != nil {
			return PlanningTotal{}, err
		}
		if cached {
			return out, nil
		}
		if done {
			break
		}
		if planningPaged != nil {
			planningPaged()
		}
	}
	out.Collections = len(collections)
	if first == last {
		// Only counters read from one committed version are kept for it.
		s.planningTotalsCache.Store(&planningTotalsSnapshot{txID: first, totals: out})
	}
	return out, nil
}
