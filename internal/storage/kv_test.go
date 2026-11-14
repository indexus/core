package storage

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	bolt "go.etcd.io/bbolt"
)

// A new store is its records directory: no bbolt file, before or after a
// write and a reopen.
func TestNewStoreHasNoBboltFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node.causal.db")
	s, _ := bulkStore(t, path)
	if _, err := s.Write("w", Record{Collection: bulkCollection, Location: "B", ID: "x", Metrics: []float64{1}}); err != nil {
		t.Fatal(err)
	}
	s.Close()
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("a bbolt file exists: %v", err)
	}
	s, err := OpenWithOptions(path, "D", "test", 1<<30, Options{NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if got := inventoryOf(t, s); len(got) != 1 {
		t.Fatalf("after reopen: %v", got)
	}
}

// A store whose control state was a bbolt file beside its rows moves it
// into control rows once and renames the file; a bbolt file that holds its
// records too is refused.
func TestBboltControlFileIsMigratedOnce(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node.causal.db")
	db, err := bolt.Open(path, 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	err = db.Update(func(tx *bolt.Tx) error {
		meta, _ := tx.CreateBucket(metaBucket)
		meta.Put(storageFormatKey, storageFormat)
		meta.Put(identityKey, []byte("test\x00D"))
		meta.Put(storageIDKey, []byte("00112233445566778899aabbccddeeff"))
		meta.Put(engineKey, engineZonelog)
		live, _ := tx.CreateBucket(liveBucket)
		zone, _ := live.CreateBucket([]byte("Demo\x00ab"))
		zone.Put(sequenceKey, number(7))
		zone.Put([]byte{receiptPrefix, 'r'}, []byte("receipt"))
		return nil
	})
	db.Close()
	if err != nil {
		t.Fatal(err)
	}
	s, err := OpenWithOptions(path, "D", "test", 1<<30, Options{NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	check := func(s *Store) {
		t.Helper()
		err := s.view(func(tx *Tx) error {
			z := tx.Bucket(liveBucket).Bucket([]byte("Demo\x00ab"))
			if z == nil || sequence(z) != 7 || string(z.Get([]byte{receiptPrefix, 'r'})) != "receipt" || storageID(tx) != "00112233445566778899aabbccddeeff" {
				return errors.New("control state not migrated")
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	check(s)
	s.Close()
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("the bbolt file is still there")
	}
	if _, err := os.Stat(path + ".migrated"); err != nil {
		t.Fatal(err)
	}
	if s, err = OpenWithOptions(path, "D", "test", 1<<30, Options{NoSync: true}); err != nil {
		t.Fatal(err)
	}
	check(s)
	s.Close()

	old := filepath.Join(t.TempDir(), "old.causal.db")
	if db, err = bolt.Open(old, 0600, nil); err != nil {
		t.Fatal(err)
	}
	db.Update(func(tx *bolt.Tx) error {
		meta, _ := tx.CreateBucket(metaBucket)
		return meta.Put(causalKey, []byte("{}"))
	})
	db.Close()
	if _, err := OpenWithOptions(old, "D", "test", 1<<30, Options{NoSync: true}); !errors.Is(err, ErrOldEngine) {
		t.Fatalf("a bbolt file with its records: %v", err)
	}
}
