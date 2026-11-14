package storage

import "testing"

// testKV is a bare control store for the group-commit tests: what a raw
// bbolt file was to them.
type testKV struct{ s *Store }

func openTestKV(t testing.TB, path string) (*testKV, error) {
	rows, err := openZonelogRows(RecordsDir(path), true)
	if err != nil {
		return nil, err
	}
	return &testKV{&Store{rows: rows, path: path}}, nil
}

func (k *testKV) Update(fn func(*Tx) error) error { return k.s.update(fn) }
func (k *testKV) View(fn func(*Tx) error) error   { return k.s.view(fn) }
func (k *testKV) Close() error                    { return k.s.rows.close() }
