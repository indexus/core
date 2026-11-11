package storage

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

func TestQuotaReservationKeepsGrowthWritableDuringSnapshot(t *testing.T) {
	path := filepath.Join(t.TempDir(), "growth.db")
	store, err := Open(path, "D", "test", 64<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() > 320<<20 {
		t.Fatalf("reservation allocated disk: %d", info.Size())
	}
	snapshot, err := store.db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Rollback()
	done := make(chan error, 1)
	go func() {
		done <- store.db.Update(func(tx *bolt.Tx) error {
			bucket, err := tx.CreateBucketIfNotExists([]byte("growth-probe"))
			if err != nil {
				return err
			}
			return bucket.Put([]byte("payload"), bytes.Repeat([]byte{1}, 20<<20))
		})
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		// Release the reader before waiting/closing so even a regression cleans up.
		snapshot.Rollback()
		<-done
		t.Fatal("file growth blocked behind the open read snapshot")
	}
	if snapshot.Bucket([]byte("growth-probe")) != nil {
		t.Fatal("snapshot isolation lost")
	}
}
