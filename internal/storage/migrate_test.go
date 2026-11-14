package storage

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
	"github.com/indexus/go-indexus-core/internal/zonelog"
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
			z := zoneTable(key(liveBucket, []byte("Demo\x00ab")))
			if z.seq(tx) != 7 || string(z.get(tx, receiptPrefix, []byte("r"))) != "receipt" || storageID(tx) != "00112233445566778899aabbccddeeff" {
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

// A store written while control rows kept bbolt's buckets also has a row
// 'b' per bucket. It reads, counts and digests as the same control state:
// a bucket row is a row below its parent, as the bucket was.
func TestBucketRowsOfTheEarlierLayoutReadTheSame(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node.causal.db")
	s := openTestData(t, path, "D")
	fixDigestIdentity(t, s)
	initTestCausal(t, s)
	writeDigestSequence(t, s)
	want, used := diskDigest(t, s), usageOf(t, s)
	// Every bucket a path passes through gets its row, and an empty transfer
	// reserved by Prepare was an empty bucket.
	var buckets []zonelog.Mutation
	err := s.view(func(tx *Tx) error {
		seen := map[string]bool{}
		return tx.rows("", "", func(path string, _ []byte) bool {
			parent := ""
			for _, e := range split(path)[:len(split(path))-1] {
				if parent += element(e); !seen[parent] {
					seen[parent] = true
					buckets = append(buckets, zonelog.Mutation{Record: zonelog.Record{Collection: kvCollection, Location: "@", ID: parent, Payload: []byte{'b'}}})
				}
			}
			return true
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.rows.db.Apply(buckets, nil); err != nil {
		t.Fatal(err)
	}
	s.Close()
	if s, err = OpenWithOptions(path, "D", "test", 1<<24, Options{NoSync: true}); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if got := diskDigest(t, s); got != want {
		t.Fatalf("digest %s, want %s", got, want)
	}
	if got := usageOf(t, s); got != used {
		t.Fatalf("usage %+v, want %+v", got, used)
	}
	if _, err := s.Write("w", Record{Collection: "Demo000000000000", Location: "ac", ID: "r9", Metrics: []float64{1}}); err != nil {
		t.Fatal(err)
	}
	assertStoredUsage(t, s)
	t0 := zonelog.Record{Collection: kvCollection, Location: "@", ID: key(stagingBucket, []byte("t0")), Payload: []byte{'b'}}
	if _, err = s.rows.db.Apply([]zonelog.Mutation{{Record: t0}}, nil); err != nil {
		t.Fatal(err)
	}
	if got := usageOf(t, s); got.Staging != used.Staging+2 {
		t.Fatalf("an empty bucket counts its name: %+v", got)
	}
	if err := s.BeginCausalMove(causal.Holder{VNode: "D", Host: "h", Storage: "elsewhere"}); !errors.Is(err, ErrNotReady) {
		t.Fatalf("an empty reserved transfer must block a move: %v", err)
	}
}

func usageOf(t *testing.T, s *Store) protocol.ResourceCounters {
	t.Helper()
	var used protocol.ResourceCounters
	err := s.view(func(tx *Tx) error {
		var err error
		used, err = s.dataUsage(tx)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return used
}
