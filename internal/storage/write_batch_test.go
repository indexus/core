package storage

import (
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

func waitDiskBatch(t *testing.T, b *diskBatch, predicate func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		b.mu.Lock()
		ready := predicate()
		b.mu.Unlock()
		if ready {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("batch did not reach the expected state")
}

func TestDiskBatchCoalescesBehindBusyCommitAndDrainsOnClose(t *testing.T) {
	for _, size := range []int{16, 256} {
		t.Run(fmt.Sprintf("max=%d", size), func(t *testing.T) { testBusyDiskBatch(t, size) })
	}
}

func testBusyDiskBatch(t *testing.T, size int) {
	path := filepath.Join(t.TempDir(), "disk.db")
	db, err := bolt.Open(path, 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	b := newDiskBatch(db.Update, size, time.Millisecond)
	entered, release := make(chan struct{}), make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	results := make(chan error, 65)
	txIDs := make(chan int, 65)
	go func() {
		results <- b.apply(func(tx *bolt.Tx) error {
			close(entered)
			<-release
			txIDs <- tx.ID()
			_, err := tx.CreateBucket([]byte("rows"))
			return err
		})
	}()
	<-entered
	for i := range 64 {
		go func() {
			results <- b.apply(func(tx *bolt.Tx) error {
				txIDs <- tx.ID()
				return tx.Bucket([]byte("rows")).Put([]byte(fmt.Sprint(i)), []byte("durable"))
			})
		}()
	}
	waitDiskBatch(t, b, func() bool { return len(b.pending) == 64 })
	closed := make(chan struct{})
	go func() { b.close(); close(closed) }()
	waitDiskBatch(t, b, func() bool { return b.closed })
	if err := b.apply(func(*bolt.Tx) error { return nil }); !errors.Is(err, bolt.ErrDatabaseNotOpen) {
		t.Fatalf("submission after close = %v", err)
	}
	if len(results) != 0 {
		t.Fatal("ACK escaped before the blocked transaction committed")
	}
	select {
	case <-closed:
		t.Fatal("close discarded pending writes")
	default:
	}
	close(release)
	for range 65 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	<-closed
	commits := map[int]bool{}
	for range 65 {
		commits[<-txIDs] = true
	}
	if want := 1 + (64+size-1)/size; len(commits) != want {
		t.Fatalf("pending writes fragmented into %d commits, want %d", len(commits), want)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = bolt.Open(path, 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.View(func(tx *bolt.Tx) error {
		if got := tx.Bucket([]byte("rows")).Stats().KeyN; got != 64 {
			return fmt.Errorf("reopened rows=%d want 64", got)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestDiskBatchCallbackFailureKeepsSiblingCommits(t *testing.T) {
	db, err := bolt.Open(filepath.Join(t.TempDir(), "failure.db"), 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Update(func(tx *bolt.Tx) error { _, err := tx.CreateBucket([]byte("rows")); return err }); err != nil {
		t.Fatal(err)
	}
	b := newDiskBatch(db.Update, 256, 10*time.Millisecond)
	defer b.close()
	results := make(chan error, 3)
	for _, key := range []string{"before", "bad", "after"} {
		go func() {
			results <- b.apply(func(tx *bolt.Tx) error {
				if err := tx.Bucket([]byte("rows")).Put([]byte(key), []byte("value")); err != nil {
					return err
				}
				if key == "bad" {
					return ErrConflict
				}
				return nil
			})
		}()
	}
	failures := 0
	for range 3 {
		err := <-results
		if errors.Is(err, ErrConflict) {
			failures++
		} else if err != nil {
			t.Fatal(err)
		}
	}
	if failures != 1 {
		t.Fatalf("failures=%d", failures)
	}
	if err := db.View(func(tx *bolt.Tx) error {
		rows := tx.Bucket([]byte("rows"))
		if rows.Get([]byte("bad")) != nil || rows.Get([]byte("before")) == nil || rows.Get([]byte("after")) == nil {
			return fmt.Errorf("rollback lost siblings or retained the rejected mutation")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
