package storage

import bolt "go.etcd.io/bbolt"

// Revision is the exact committed Bolt transaction visible to a new reader.
// It is a conservative invalidation key: unrelated metadata commits can cause
// extra work, but unchanged storage cannot hide a committed data mutation.
func (s *Store) Revision() (uint64, error) {
	var revision uint64
	err := s.db.View(func(tx *bolt.Tx) error { revision = uint64(tx.ID()); return nil })
	return revision, err
}
