package storage

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"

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
	applied := false
	var result Mutation
	var previous *Record
	z, err := recordZone(r)
	if err != nil {
		return result, nil, false, err
	}
	if requestID == "" {
		return result, nil, false, fmt.Errorf("mutation identity required")
	}
	// Encode immutable input before acquiring Bolt's single writer. Reuse
	// these bytes for both request identity and canonical stored data.
	recordRaw, err := json.Marshal(r)
	if err != nil {
		return result, nil, false, err
	}
	requestDigest := sha256.Sum256(recordRaw)
	zoneKey, requestKey, recordKey := zoneBytes(z), []byte(requestID), []byte(r.ID)
	// Cheap read of authority before taking the write lock: a frozen or
	// non-owned zone must not queue behind handoff disk work. The Batch path
	// still re-checks under the write lock.
	if err := s.db.View(func(tx *bolt.Tx) error { return s.causalWritable(tx, z) }); err != nil {
		return result, nil, false, err
	}
	// refuse is set when this write cannot proceed but must not fail its
	// group: returning an error from a callback aborts every other write
	// grouped in the same batch. Under a handoff freeze that means one frozen
	// zone stalls every concurrent write on the same disk, the open-loop
	// generator queue explodes, and the handoff itself starves for the write
	// lock. Soft-refuse keeps the batch commit for siblings and surfaces the
	// refusal only to this caller.
	var refuse error
	apply := func(tx *bolt.Tx) error {
		// The group committer may replay a callback when another one fails.
		// Reset caller-visible state before every execution.
		applied = false
		previous = nil
		result = Mutation{}
		refuse = nil
		meta := tx.Bucket(metaBucket)
		if err := s.causalWritable(tx, z); err != nil {
			refuse = err
			return nil
		}
		ops := tx.Bucket(operationsBucket)
		if raw := ops.Get(requestKey); raw != nil {
			var old RequestReceipt
			if err := json.Unmarshal(raw, &old); err != nil {
				return err
			}
			if old.Digest != requestDigest || old.RequestID != requestID || old.Collection != r.Collection || old.Location != r.Location {
				refuse = ErrConflict
				return nil
			}
			result = Mutation{RequestID: requestID, Seq: old.Seq, Record: r}
			return nil
		}
		usage, err := storedDataUsage(tx)
		if err != nil {
			return err
		}
		live := tx.Bucket(liveBucket)
		newLiveZone := live.Bucket(zoneKey) == nil
		b, err := zoneBucket(live, z)
		if err != nil {
			return err
		}
		if newLiveZone {
			usage.Owned += int64(len(zoneKey))
		}
		if sequence(b) == ^uint64(0) {
			return ErrSequence
		}
		planning, err := planningCountersForApply(tx, zoneKey, b, newLiveZone)
		if err != nil {
			return err
		}
		result = Mutation{requestID, sequence(b) + 1, r}
		recordEntry := zoneRecords(b).entry(recordKey)
		oldRecord := recordEntry.value
		if oldRecord != nil {
			var prior Record
			if err := json.Unmarshal(oldRecord, &prior); err != nil {
				return err
			}
			previous = &prior
		}
		if err := planning.replaceRecord(oldRecord, previous, recordRaw, r); err != nil {
			return err
		}
		usage.Owned += recordEntry.delta(recordRaw)
		if err := recordEntry.put(recordRaw); err != nil {
			return err
		}
		usage.Owned += entryDelta(b, sequenceKey, number(result.Seq))
		if err := b.Put(sequenceKey, number(result.Seq)); err != nil {
			return err
		}
		if !s.omitHistory {
			history := tx.Bucket(historyBucket)
			newHistoryZone := history.Bucket(zoneKey) == nil
			log, err := history.CreateBucketIfNotExists(zoneKey)
			if err != nil {
				return err
			}
			if newHistoryZone {
				usage.Owned += int64(len(zoneKey))
			}
			mutationRaw, err := json.Marshal(result)
			if err != nil {
				return err
			}
			usage.Owned += entryDelta(log, number(result.Seq), mutationRaw)
			if err := log.Put(number(result.Seq), mutationRaw); err != nil {
				return err
			}
		}
		zoneOps := zoneOperations(b)
		operationRaw, err := json.Marshal(requestReceipt(result, requestDigest))
		if err != nil {
			return err
		}
		requestEntry := zoneOps.entry(requestKey)
		if err := planning.replaceRequest(requestEntry.value, operationRaw); err != nil {
			return err
		}
		usage.Owned += requestEntry.delta(operationRaw)
		if err := requestEntry.put(operationRaw); err != nil {
			return err
		}
		usage.Owned += entryDelta(ops, requestKey, operationRaw)
		if err := ops.Put(requestKey, operationRaw); err != nil {
			return err
		}
		planning.seq = result.Seq
		if err := putPlanningCounters(tx, zoneKey, planning); err != nil {
			return err
		}
		if usage.PhysicalLoad() > s.capacity {
			return ErrDataCapacity
		}
		if err := putJSON(meta, usageKey, usage); err != nil {
			return err
		}
		if err := noteColdWrite(tx); err != nil {
			return err
		}
		applied = true
		if newLiveZone {
			if err := s.noteMigrationZone(tx, z); err != nil {
				return err
			}
		}
		return nil
	}
	// Weight includes encoded data, retained metric storage, identities and
	// callback bookkeeping. It is an admission budget, not an RSS estimator.
	weight := int64(len(recordRaw)+len(zoneKey)+len(requestKey)+len(recordKey)+len(r.Collection)+len(r.Location)+len(r.ID)) + int64(len(r.Metrics))*8 + 256
	err = s.writes.submit(ctx, weight, apply)
	if err == nil {
		err = refuse
	}
	if err != nil || !applied {
		previous = nil
	}
	return result, previous, applied && err == nil, err
}
