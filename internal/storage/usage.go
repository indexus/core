package storage

import (
	"bytes"
	"encoding/json"
	"errors"

	"github.com/indexus/go-indexus-core/internal/protocol"
)

func (s *Store) dataUsage(tx *Tx) (protocol.ResourceCounters, error) {
	var out protocol.ResourceCounters
	rows, err := s.rows.bytes(tx)
	if err != nil {
		return out, err
	}
	out.Owned += rows
	for _, name := range [][]byte{liveBucket, historyBucket, operationsBucket, stagingBucket, transferBucket} {
		used, err := tx.size(key(name))
		if err != nil {
			return out, err
		}
		if bytes.Equal(name, stagingBucket) || bytes.Equal(name, transferBucket) {
			out.Staging += used
		} else {
			out.Owned += used
		}
	}
	// Activation copies incoming operation receipts into the node-wide replay
	// ledger. Reserve those bytes before readiness, so an acknowledged receiver
	// cannot discover a capacity shortfall after the topology has committed.
	reserved := map[string][]byte{}
	staging := key(stagingBucket)
	var failed error
	err = tx.each(staging, "", func(path string, v []byte) bool {
		elems := split(path[len(staging):]) // session, zone, key
		if len(elems) != 3 || len(elems[2]) == 0 || elems[2][0] != receiptPrefix {
			return true
		}
		k := elems[2][1:]
		prior := tx.value(key(operationsBucket, k))
		if prior == nil {
			prior = reserved[string(k)]
		}
		if prior == nil {
			reserved[string(k)] = v
			out.ReservedIncoming += int64(len(k)) + int64(len(v))
		} else if !bytes.Equal(prior, v) {
			failed = ErrConflict
		}
		return failed == nil
	})
	return out, errors.Join(err, failed)
}

func entryDelta(bucket *Bucket, key, value []byte) int64 {
	old := bucket.Get(key)
	if old == nil {
		return int64(len(key) + len(value))
	}
	return int64(len(value) - len(old))
}

func (s *Store) storedDataUsage(tx *Tx) (protocol.ResourceCounters, error) {
	var used protocol.ResourceCounters
	if raw := tx.Bucket(metaBucket).Get(usageKey); raw != nil {
		if err := json.Unmarshal(raw, &used); err != nil {
			return used, err
		}
		return used, nil
	}
	return s.dataUsage(tx)
}

func (s *Store) CapacityUsage() (int64, protocol.ResourceCounters, error) {
	var used protocol.ResourceCounters
	err := s.view(func(tx *Tx) error {
		var err error
		used, err = s.storedDataUsage(tx)
		return err
	})
	return s.capacity, used, err
}

// checkCapacity bounds encoded keys and values of every data allocation,
// including retry receipts, mutation logs and staging. B-tree pages and control
// metadata need additional filesystem headroom; this is not a filesystem quota.
func (s *Store) checkCapacity(tx *Tx) error {
	used, err := s.dataUsage(tx)
	if err != nil {
		return err
	}
	return s.persistCapacity(tx, used)
}

func (s *Store) persistCapacity(tx *Tx, used protocol.ResourceCounters) error {
	remaining := s.capacity
	for _, part := range []int64{used.Owned, used.Residual, used.Staging, used.ReservedIncoming} {
		if part < 0 || part > remaining {
			return ErrDataCapacity
		}
		remaining -= part
	}
	return putJSON(tx.Bucket(metaBucket), usageKey, used)
}
