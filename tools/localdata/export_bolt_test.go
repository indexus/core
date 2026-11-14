package main

import (
	"encoding/json"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/indexus/go-indexus-core/internal/storage"
	bolt "go.etcd.io/bbolt"
)

// A node from before zonelog keeps its records in its bbolt file: the
// export reads them from there, and only them.
func TestExportReadsRecordsOfABboltFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node.causal.db")
	want := storage.Record{Collection: "Demo000000000000", Location: "ab", ID: "r1", Metrics: []float64{2}, Payload: json.RawMessage(`{"a":1}`)}
	db, err := bolt.Open(path, 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	err = db.Update(func(tx *bolt.Tx) error {
		meta, _ := tx.CreateBucket([]byte("meta"))
		meta.Put([]byte("storage-format"), []byte("indexus-flat-1"))
		live, _ := tx.CreateBucket([]byte("live"))
		zone, _ := live.CreateBucket([]byte("Demo000000000000\x00ab"))
		raw, _ := json.Marshal(want)
		zone.Put([]byte("\x01r1"), raw)
		return zone.Put([]byte("\x02request"), []byte(`{}`))
	})
	db.Close()
	if err != nil {
		t.Fatal(err)
	}
	var got []storage.Record
	if err := exportOffline(path, func(r storage.Record) error { got = append(got, r); return nil }); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, []storage.Record{want}) {
		t.Fatalf("got %+v", got)
	}
}
