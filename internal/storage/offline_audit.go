package storage

import (
	bolt "go.etcd.io/bbolt"
	"os"
	"strings"
	"time"
)

// OfflineDiskAudit separates logical values from Bolt page allocation.
type OfflineDiskAudit struct {
	File                              string
	FileBytes                         int64
	PageSize, FreePages, PendingPages int
	Buckets                           map[string]DiskBucketAudit
	Collections                       map[string]DiskTotals
}

func AuditOfflineFile(path string) (report OfflineDiskAudit, err error) {
	err = auditOfflineFile(path, &report)
	return
}
func auditOfflineFile(path string, report *OfflineDiskAudit) error {
	db, err := bolt.Open(path, 0600, &bolt.Options{ReadOnly: true, PreLoadFreelist: true, Timeout: time.Second})
	if err != nil {
		return err
	}
	defer db.Close()
	*report = OfflineDiskAudit{File: path, PageSize: db.Info().PageSize, Buckets: map[string]DiskBucketAudit{}, Collections: map[string]DiskTotals{}}
	st, err := os.Stat(path)
	if err != nil {
		return err
	}
	report.FileBytes = st.Size()
	err = db.View(func(tx *bolt.Tx) error {
		err := tx.ForEach(func(k []byte, b *bolt.Bucket) error {
			t, e := scan(b)
			if e != nil {
				return e
			}
			report.Buckets[string(k)] = DiskBucketAudit{t, b.Stats()}
			return nil
		})
		if err != nil {
			return err
		}
		live := tx.Bucket([]byte("live"))
		if live == nil {
			return nil
		}
		return live.ForEach(func(k, v []byte) error {
			if v != nil {
				return nil
			}
			c := strings.SplitN(string(k), "\x00", 2)[0]
			t, e := scan(live.Bucket(k))
			if e != nil {
				return e
			}
			old := report.Collections[c]
			old.Values += t.Values
			old.KeyBytes += t.KeyBytes
			old.ValueBytes += t.ValueBytes
			old.Buckets += t.Buckets
			report.Collections[c] = old
			return nil
		})
	})
	if err != nil {
		return err
	}
	stats := db.Stats()
	report.FreePages = stats.FreePageN
	report.PendingPages = stats.PendingPageN
	return nil
}

type DiskTotals struct{ Values, KeyBytes, ValueBytes, Buckets int64 }
type DiskBucketAudit struct {
	Logical DiskTotals
	Stats   bolt.BucketStats
}

func scan(b *bolt.Bucket) (DiskTotals, error) {
	t := DiskTotals{Buckets: 1}
	err := b.ForEach(func(k, v []byte) error {
		t.KeyBytes += int64(len(k))
		if v != nil {
			t.Values++
			t.ValueBytes += int64(len(v))
			return nil
		}
		child, e := scan(b.Bucket(k))
		if e != nil {
			return e
		}
		t.Values += child.Values
		t.KeyBytes += child.KeyBytes
		t.ValueBytes += child.ValueBytes
		t.Buckets += child.Buckets
		return nil
	})
	return t, err
}
