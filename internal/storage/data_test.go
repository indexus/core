package storage

import (
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
	bolt "go.etcd.io/bbolt"
)

func openTestData(t *testing.T, path, node string) *Store {
	t.Helper()
	s, err := Open(path, node, "test", 1<<24)
	if err != nil {
		t.Fatal(err)
	}
	return s
}
func initTestCausal(t *testing.T, store *Store) {
	t.Helper()
	holder, err := store.CausalHolder(store.node)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.InitCausal(protocol.VNodeDescriptor{Name: store.node, ID: protocol.ID{1}}, causal.Genesis{Cluster: store.cluster, Holder: holder}); err != nil {
		t.Fatal(err)
	}
}

func TestOmitHistoryKeepsTheLiveRecordOnly(t *testing.T) {
	t.Setenv("INDEXUS_STORAGE_ENGINE", EngineBbolt) // it reads the live bucket
	store, err := OpenWithOptions(filepath.Join(t.TempDir(), "quiet.db"), "D", "test", 1<<24, Options{OmitHistory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	initTestCausal(t, store)
	record := Record{Collection: "Demo000000000000", Location: "aa", ID: "row"}
	if _, err = store.Write("once", record); err != nil {
		t.Fatal(err)
	}
	zone, err := recordZone(record)
	if err != nil {
		t.Fatal(err)
	}
	err = store.db.View(func(tx *bolt.Tx) error {
		if tx.Bucket(historyBucket).Bucket(zoneBytes(zone)) != nil {
			t.Fatal("mutation log was written")
		}
		if zoneRecords(tx.Bucket(liveBucket).Bucket(zoneBytes(zone))).Get([]byte(record.ID)) == nil {
			t.Fatal("live record missing")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestCapacityIncludesRetryHistoryAndRollsBackRejectedWrite(t *testing.T) {
	store, err := Open(filepath.Join(t.TempDir(), "bounded.db"), "D", "test", 4096)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	initTestCausal(t, store)
	record := Record{Collection: "Demo000000000000", Location: "aa", ID: "same-row"}
	accepted := uint64(0)
	for i := 0; i < 100; i++ {
		request := fmt.Sprintf("request-%d", i)
		m, err := store.Write(request, record)
		if errors.Is(err, ErrDataCapacity) {
			z, _ := recordZone(record)
			snap, err := store.Snapshot(z)
			if err != nil {
				t.Fatal(err)
			}
			if snap.Seq != accepted || len(snap.Requests) != int(accepted) {
				t.Fatal("rejected write entered durable state")
			}
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		accepted = m.Seq
	}
	t.Fatal("retry history escaped the capacity bound")
}

func stagedProgress(store *Store, operation string, zone protocol.ZoneKey) (uint64, error) {
	var seq uint64
	err := store.db.View(func(tx *bolt.Tx) error {
		b, err := stagedZone(tx, operation, zone)
		if err != nil {
			return err
		}
		seq = sequence(b)
		return nil
	})
	return seq, err
}

// A materialized topology is routing information, never write authority.
func TestUninitializedStoreCannotWriteFromTopologyAlone(t *testing.T) {
	store := openTestData(t, filepath.Join(t.TempDir(), "uninitialized.db"), "D")
	defer store.Close()
	view, err := protocol.NewViewFrom(1, []protocol.VNodeDescriptor{{Name: "D", ID: protocol.ID{1}}})
	if err != nil {
		t.Fatal(err)
	}
	if err = store.db.Update(func(tx *bolt.Tx) error { return putJSON(tx.Bucket(metaBucket), viewKey, encodeView(view)) }); err != nil {
		t.Fatal(err)
	}
	if _, _, err = store.Apply("attempt", Record{Collection: "Demo000000000000", Location: "aa", ID: "row"}); err == nil {
		t.Fatal("topology alone authorized a write")
	}
	if err = store.db.View(func(tx *bolt.Tx) error {
		if tx.Bucket(liveBucket).Stats().BucketN != 1 || tx.Bucket(operationsBucket).Stats().KeyN != 0 {
			t.Fatal("refused write changed durable data")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
