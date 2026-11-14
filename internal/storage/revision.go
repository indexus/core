package storage

// Revision is the last commit visible to a new reader (zonelog's seq).
// It is a conservative invalidation key: unrelated metadata commits can cause
// extra work, but unchanged storage cannot hide a committed data mutation.
func (s *Store) Revision() (uint64, error) {
	var revision uint64
	err := s.view(func(tx *Tx) error { revision = uint64(tx.ID()); return nil })
	return revision, err
}
