package storage

import (
	"context"
	"errors"
	bolt "go.etcd.io/bbolt"
	"path/filepath"
	"testing"
	"time"
)

func TestWriteAdmissionBoundsQueuedAndInFlight(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		count                int
		bytes, first, second int64
	}{{"count", 2, 100, 10, 10}, {"bytes", 10, 10, 6, 4}} {
		t.Run(tc.name, func(t *testing.T) {
			db, err := bolt.Open(filepath.Join(t.TempDir(), "limit.db"), 0600, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			b := newDiskBatchWithLimits(db.Update, 1, 0, tc.count, tc.bytes)
			entered, release := make(chan struct{}), make(chan struct{})
			defer func() {
				select {
				case <-release:
				default:
					close(release)
				}
			}()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 2)
			go func() {
				done <- b.submit(ctx, tc.first, func(tx *bolt.Tx) error {
					close(entered)
					<-release
					_, e := tx.CreateBucket([]byte("committed"))
					return e
				})
			}()
			<-entered
			go func() {
				done <- b.submit(context.Background(), tc.second, func(tx *bolt.Tx) error { return tx.Bucket([]byte("committed")).Put([]byte("row"), []byte("value")) })
			}()
			waitDiskBatch(t, b, func() bool { return len(b.pending) == 1 })
			called := false
			err = b.submit(context.Background(), 1, func(*bolt.Tx) error { called = true; return nil })
			var overload *WriteAdmissionError
			if !errors.Is(err, ErrWriteOverload) || !errors.As(err, &overload) || called {
				t.Fatalf("overload=%v callback=%v", err, called)
			}
			cancel()
			select {
			case e := <-done:
				t.Fatalf("accepted call returned before commit: %v", e)
			default:
			}
			rejected, cancelRejected := context.WithCancel(context.Background())
			cancelRejected()
			if err = b.submit(rejected, 1, func(*bolt.Tx) error { called = true; return nil }); !errors.Is(err, context.Canceled) || called {
				t.Fatalf("canceled admission: %v", err)
			}
			close(release)
			for range 2 {
				if e := <-done; e != nil {
					t.Fatal(e)
				}
			}
			waitDiskBatch(t, b, func() bool { return b.admitted == 0 && b.admittedBytes == 0 })
			// A failed callback must also release both budgets, including its isolated replay.
			if e := b.submit(context.Background(), tc.first, func(*bolt.Tx) error { return ErrConflict }); !errors.Is(e, ErrConflict) {
				t.Fatal(e)
			}
			if e := b.submit(context.Background(), tc.first, func(*bolt.Tx) error { return nil }); e != nil {
				t.Fatal(e)
			}
			b.close()
			if err = b.submit(context.Background(), 1, func(*bolt.Tx) error { return nil }); !errors.Is(err, bolt.ErrDatabaseNotOpen) {
				t.Fatal(err)
			}
			if e := db.View(func(tx *bolt.Tx) error {
				if string(tx.Bucket([]byte("committed")).Get([]byte("row"))) != "value" {
					t.Fatal("accepted write missing")
				}
				return nil
			}); e != nil {
				t.Fatal(e)
			}
		})
	}
}

func TestWriteAdmissionOversizedAndCanceledNeverRuns(t *testing.T) {
	db, err := bolt.Open(filepath.Join(t.TempDir(), "oversized.db"), 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	b := newDiskBatchWithLimits(db.Update, 128, time.Millisecond, 10, 32)
	defer b.close()
	if err = b.submit(context.Background(), 33, func(*bolt.Tx) error { t.Fatal("oversized callback ran"); return nil }); !errors.Is(err, ErrWriteOverload) {
		t.Fatal(err)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.running || b.admitted != 0 || b.admittedBytes != 0 {
		t.Fatal("refused request consumed budget")
	}
}
