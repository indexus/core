package storage

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math"

	"github.com/indexus/go-indexus-core/internal/protocol"
	bolt "go.etcd.io/bbolt"
)

func (s *Store) Write(requestID string, r Record) (Mutation, error) {
	mutation, _, err := s.Apply(requestID, r)
	return mutation, err
}

// Apply reports whether this call committed a new mutation, for pressure
// metering. Replayed requests must not be counted as newly accepted writes.
func (s *Store) Apply(requestID string, r Record) (Mutation, bool, error) {
	mutation, _, applied, err := s.ApplyRecord(requestID, r)
	return mutation, applied, err
}

// ApplyRecord also returns the record previously stored under the same ID when
// a new mutation commits. Derived summaries update by exact delta from it
// instead of rescanning the zone after every write.
func (s *Store) ApplyRecord(requestID string, r Record) (Mutation, *Record, bool, error) {
	return s.ApplyRecordContext(context.Background(), requestID, r)
}

// ApplyRecordContext observes cancellation before admission. After admission it
// returns the actual committed/refused result, even if the caller disconnects;
// retrying the same RequestID remains idempotent.
func (s *Store) ApplyRecordContext(ctx context.Context, requestID string, r Record) (Mutation, *Record, bool, error) {
	if err := ctx.Err(); err != nil {
		return Mutation{}, nil, false, err
	}
	w, err := newWriteRequest(requestID, r)
	if err != nil {
		return Mutation{}, nil, false, err
	}
	// Cheap read of authority before taking the write lock: a frozen or
	// non-owned zone must not queue behind handoff disk work. The Batch path
	// still re-checks under the write lock.
	// It reads no row, so it does not wait for an update in flight.
	if err := s.db.View(func(tx *bolt.Tx) error { return s.causalWritable(tx, w.zone) }); err != nil {
		return Mutation{}, nil, false, err
	}
	var out writeOutcome
	apply := func(tx *bolt.Tx) error {
		// The group committer may replay a callback when another one fails.
		// Reset caller-visible state before every execution.
		out = writeOutcome{}
		return s.applyWrite(tx, w, &out)
	}
	err = s.writes.submit(ctx, w.weight(), apply)
	if err == nil {
		err = out.refuse
	}
	if err != nil || !out.applied {
		out.previous = nil
	}
	return out.result, out.previous, out.applied && err == nil, err
}

// writeRequest is a write's immutable input, encoded once before acquiring
// Bolt's single writer. The same bytes serve as request identity and as the
// canonical stored record.
type writeRequest struct {
	zone      protocol.ZoneKey
	requestID string
	record    Record
	recordRaw []byte
	digest    [32]byte
	zoneKey   []byte
	// requestKey and recordKey are the Bolt keys of the receipt and the record.
	requestKey []byte
	recordKey  []byte
}

func newWriteRequest(requestID string, r Record) (*writeRequest, error) {
	z, err := recordZone(r)
	if err != nil {
		return nil, err
	}
	if requestID == "" {
		return nil, fmt.Errorf("mutation identity required")
	}
	if r.Weight < 0 || math.IsNaN(r.Weight) || math.IsInf(r.Weight, 0) {
		return nil, fmt.Errorf("record weight %v", r.Weight)
	}
	if r.Weight == 1 {
		r.Weight = 0 // one form for one value: the JSON omits it
	}
	recordRaw, err := json.Marshal(r)
	if err != nil {
		return nil, err
	}
	return &writeRequest{
		zone:       z,
		requestID:  requestID,
		record:     r,
		recordRaw:  recordRaw,
		digest:     sha256.Sum256(recordRaw),
		zoneKey:    zoneBytes(z),
		requestKey: []byte(requestID),
		recordKey:  []byte(r.ID),
	}, nil
}

// weight includes encoded data, retained metric storage, identities and
// callback bookkeeping. It is an admission budget, not an RSS estimator.
func (w *writeRequest) weight() int64 {
	r := w.record
	return int64(len(w.recordRaw)+len(w.zoneKey)+len(w.requestKey)+len(w.recordKey)+len(r.Collection)+len(r.Location)+len(r.ID)) + int64(len(r.Metrics))*8 + 256
}

// writeOutcome is what one execution of the write callback reports to its caller.
type writeOutcome struct {
	result   Mutation
	previous *Record
	applied  bool
	// refuse is set when this write cannot proceed but must not fail its
	// group: returning an error from a callback aborts every other write
	// grouped in the same batch. Under a handoff freeze that means one frozen
	// zone stalls every concurrent write on the same disk, the open-loop
	// generator queue explodes, and the handoff itself starves for the write
	// lock. Soft-refuse keeps the batch commit for siblings and surfaces the
	// refusal only to this caller.
	refuse error
}

// applyWrite runs inside the batch transaction: authority, then replay, then
// the new mutation.
func (s *Store) applyWrite(tx *bolt.Tx, w *writeRequest, out *writeOutcome) error {
	if err := s.causalWritable(tx, w.zone); err != nil {
		out.refuse = err
		return nil
	}
	if known, err := replayReceipt(tx, w, out); known || err != nil {
		return err
	}
	usage, err := s.storedDataUsage(tx)
	if err != nil {
		return err
	}
	b, newLiveZone, err := openLiveZone(tx, w, &usage)
	if err != nil {
		return err
	}
	// The per-zone planning counters are bbolt's: with rows elsewhere they
	// are counted from the rows when asked (walkPlanningStats).
	var planning *planningCounters
	if !s.lockRows {
		counters, err := planningCountersForApply(tx, w.zoneKey, b, newLiveZone)
		if err != nil {
			return err
		}
		planning = &counters
	}
	totals := &writeTotals{planning: planning, usage: usage}
	out.result = Mutation{w.requestID, sequence(b) + 1, w.record}
	if err := s.putLiveRecord(tx, b, w, out, totals); err != nil {
		return err
	}
	if err := s.appendHistory(tx, w, out.result, &totals.usage); err != nil {
		return err
	}
	if err := putRequestReceipts(tx, b, w, out.result, totals); err != nil {
		return err
	}
	if err := s.putWriteTotals(tx, w.zoneKey, out.result.Seq, totals); err != nil {
		return err
	}
	out.applied = true
	if newLiveZone {
		return s.noteMigrationZone(tx, w.zone)
	}
	return nil
}

// writeTotals are the derived counters one write updates by exact delta: the
// zone's planning statistics and the node's data usage.
type writeTotals struct {
	planning *planningCounters // nil when rows are not in bbolt
	usage    protocol.ResourceCounters
}

// openLiveZone creates the zone bucket on first write and charges its key.
func openLiveZone(tx *bolt.Tx, w *writeRequest, usage *protocol.ResourceCounters) (*bolt.Bucket, bool, error) {
	live := tx.Bucket(liveBucket)
	newLiveZone := live.Bucket(w.zoneKey) == nil
	b, err := zoneBucket(live, w.zone)
	if err != nil {
		return nil, false, err
	}
	if newLiveZone {
		usage.Owned += int64(len(w.zoneKey))
	}
	if sequence(b) == ^uint64(0) {
		return nil, false, ErrSequence
	}
	return b, newLiveZone, nil
}

// putLiveRecord replaces the record and advances the zone sequence, reporting
// the record it replaced so derived summaries can update by exact delta.
func (s *Store) putLiveRecord(tx *bolt.Tx, b *bolt.Bucket, w *writeRequest, out *writeOutcome, totals *writeTotals) error {
	prior, err := s.rows.get(tx, w.zone, w.record.ID)
	if err != nil {
		return err
	}
	var oldRecord []byte
	oldSize := -1
	if prior != nil {
		previous, err := prior.decode()
		if err != nil {
			return err
		}
		out.previous, oldSize = &previous, prior.size
		if totals.planning != nil {
			if oldRecord, err = prior.json(); err != nil {
				return err
			}
		}
	}
	if totals.planning != nil {
		if err := totals.planning.replaceRecord(oldRecord, out.previous, w.recordRaw, w.record); err != nil {
			return err
		}
	}
	size, err := s.rows.size(w.record, w.recordRaw)
	if err != nil {
		return err
	}
	totals.usage.Owned += rowDelta(len(w.recordKey), oldSize, size)
	if err := s.rows.put(tx, w.zone, w.record, w.recordRaw); err != nil {
		return err
	}
	seq := number(out.result.Seq)
	totals.usage.Owned += entryDelta(b, sequenceKey, seq)
	return b.Put(sequenceKey, seq)
}

// rowDelta is what replacing a row of size old (-1: none) by one of size
// size changes in the usage counted against capacity: a new row also pays
// its key, 1+id bytes.
func rowDelta(id, old, size int) int64 {
	if old < 0 {
		return int64(1 + id + size)
	}
	return int64(size - old)
}

// appendHistory logs the mutation for a later handoff replay, unless the
// store was opened without history.
func (s *Store) appendHistory(tx *bolt.Tx, w *writeRequest, m Mutation, usage *protocol.ResourceCounters) error {
	if s.omitHistory {
		return nil
	}
	history := tx.Bucket(historyBucket)
	newHistoryZone := history.Bucket(w.zoneKey) == nil
	log, err := history.CreateBucketIfNotExists(w.zoneKey)
	if err != nil {
		return err
	}
	if newHistoryZone {
		usage.Owned += int64(len(w.zoneKey))
	}
	mutationRaw, err := json.Marshal(m)
	if err != nil {
		return err
	}
	usage.Owned += entryDelta(log, number(m.Seq), mutationRaw)
	return log.Put(number(m.Seq), mutationRaw)
}

// putWriteTotals commits the derived counters, enforces capacity on the whole
// transaction and counts the write as cold activity.
func (s *Store) putWriteTotals(tx *bolt.Tx, zoneKey []byte, seq uint64, totals *writeTotals) error {
	if totals.planning != nil {
		totals.planning.seq = seq
		if err := putPlanningCounters(tx, zoneKey, *totals.planning); err != nil {
			return err
		}
	}
	if totals.usage.PhysicalLoad() > s.capacity {
		return ErrDataCapacity
	}
	if err := putJSON(tx.Bucket(metaBucket), usageKey, totals.usage); err != nil {
		return err
	}
	return noteColdWrite(tx)
}
