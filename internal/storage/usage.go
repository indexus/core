package storage

import (
	"bytes"
	"encoding/json"

	"github.com/indexus/go-indexus-core/internal/protocol"
	bolt "go.etcd.io/bbolt"
)

func bucketBytes(b *bolt.Bucket) (int64, error) {
	var used int64
	err := b.ForEach(func(k, v []byte) error {
		used += int64(len(k)) + int64(len(v))
		if v == nil {
			child, err := bucketBytes(b.Bucket(k))
			if err != nil {
				return err
			}
			used += child
		}
		return nil
	})
	return used, err
}
func (s *Store) dataUsage(tx *bolt.Tx) (protocol.ResourceCounters, error) {
	var out protocol.ResourceCounters
	rows, err := s.rows.bytes(tx)
	if err != nil {
		return out, err
	}
	out.Owned += rows
	for _, name := range [][]byte{liveBucket, historyBucket, operationsBucket, stagingBucket} {
		used, err := bucketBytes(tx.Bucket(name))
		if err != nil {
			return out, err
		}
		if bytes.Equal(name, stagingBucket) {
			out.Staging += used
		} else {
			out.Owned += used
		}
	}
	if transfers := tx.Bucket(transferBucket); transfers != nil {
		used, err := bucketBytes(transfers)
		if err != nil {
			return out, err
		}
		out.Staging += used
	}
	// Activation copies incoming operation receipts into the node-wide replay
	// ledger. Reserve those bytes before readiness, so an acknowledged receiver
	// cannot discover a capacity shortfall after the topology has committed.
	reserved := map[string][]byte{}
	staging := tx.Bucket(stagingBucket)
	err = staging.ForEach(func(sessionKey, _ []byte) error {
		session := staging.Bucket(sessionKey)
		return session.ForEach(func(zoneKey, _ []byte) error {
			ops := zoneOperations(session.Bucket(zoneKey))
			if ops == nil {
				return nil
			}
			return ops.ForEach(func(k, v []byte) error {
				prior := tx.Bucket(operationsBucket).Get(k)
				if prior == nil {
					prior = reserved[string(k)]
				}
				if prior != nil {
					if !bytes.Equal(prior, v) {
						return ErrConflict
					}
					return nil
				}
				reserved[string(k)] = v
				out.ReservedIncoming += int64(len(k)) + int64(len(v))
				return nil
			})
		})
	})
	return out, err
}

func entryDelta(bucket *bolt.Bucket, key, value []byte) int64 {
	old := bucket.Get(key)
	if old == nil {
		return int64(len(key) + len(value))
	}
	return int64(len(value) - len(old))
}

func (s *Store) storedDataUsage(tx *bolt.Tx) (protocol.ResourceCounters, error) {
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
	err := s.view(func(tx *bolt.Tx) error {
		var err error
		used, err = s.storedDataUsage(tx)
		return err
	})
	return s.capacity, used, err
}

// checkCapacity bounds encoded keys and values of every data allocation,
// including retry receipts, mutation logs and staging. B-tree pages and control
// metadata need additional filesystem headroom; this is not a filesystem quota.
func (s *Store) checkCapacity(tx *bolt.Tx) error {
	used, err := s.dataUsage(tx)
	if err != nil {
		return err
	}
	return s.persistCapacity(tx, used)
}

func (s *Store) persistCapacity(tx *bolt.Tx, used protocol.ResourceCounters) error {
	remaining := s.capacity
	for _, part := range []int64{used.Owned, used.Residual, used.Staging, used.ReservedIncoming} {
		if part < 0 || part > remaining {
			return ErrDataCapacity
		}
		remaining -= part
	}
	return putJSON(tx.Bucket(metaBucket), usageKey, used)
}
