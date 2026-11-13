package storage

import (
	"bytes"
	"context"
	"fmt"
	"github.com/indexus/go-indexus-core/internal/protocol"
	bolt "go.etcd.io/bbolt"
	"path/filepath"
	"reflect"
	"testing"
)

func TestFlatZonesPreserveRecordsReceiptsCountersAndRestart(t *testing.T) {
	s, _ := routingStore(t)
	rows := []Record{{Collection: "Demo000000000000", Location: "abc", ID: "sequence", Metrics: []float64{2, 3}}, {Collection: "Demo000000000000", Location: "abc", ID: "\x01odd", Metrics: []float64{4}}, {Collection: "Demo000000000000", Location: "abd", ID: "records", Metrics: []float64{6}}}
	for i, r := range rows {
		if _, _, _, e := s.ApplyRecord(fmt.Sprint(i), r); e != nil {
			t.Fatal(e)
		}
	}
	if _, _, applied, e := s.ApplyRecord("0", rows[0]); e != nil || applied {
		t.Fatalf("retry %v %v", applied, e)
	}
	assertPlanningParity(t, s)
	assertStoredUsage(t, s)
	snapshots, e := s.Inventory(true)
	if e != nil {
		t.Fatal(e)
	}
	if len(snapshots) != 2 || len(snapshots[0].Records) != 2 || len(snapshots[0].Requests) != 2 {
		t.Fatal(snapshots)
	}
	if e = s.db.View(func(tx *bolt.Tx) error {
		z := tx.Bucket(liveBucket).Bucket([]byte("Demo000000000000\x00abc"))
		if z.Bucket([]byte("records")) != nil || z.Bucket(operationsBucket) != nil {
			t.Fatal("nested bucket remains")
		}
		return nil
	}); e != nil {
		t.Fatal(e)
	}
	var metrics []ZoneMetrics
	if e = s.WalkInventoryMetricsContext(context.Background(), func(z ZoneMetrics) error { metrics = append(metrics, z); return nil }); e != nil || len(metrics) != 2 {
		t.Fatal(e)
	}
	path := s.db.Path()
	if e = s.Close(); e != nil {
		t.Fatal(e)
	}
	reopened, e := OpenWithOptions(path, "D", "test", 1<<26, Options{NoSync: true})
	if e != nil {
		t.Fatal(e)
	}
	defer reopened.Close()
	got, e := reopened.Inventory(true)
	if e != nil || !reflect.DeepEqual(got, snapshots) {
		t.Fatalf("restart mismatch %v", e)
	}
	if _, _, _, e = reopened.ApplyRecord("after-restart", Record{Collection: "Demo000000000000", Location: "abe", ID: "new", Metrics: []float64{8}}); e != nil {
		t.Fatal(e)
	}
	assertStoredUsage(t, reopened)
	assertPlanningParity(t, reopened)
}
func TestFlatZoneTablesClearOnlyRecordsAndPreserveCursorOrder(t *testing.T) {
	s, _ := routingStore(t)
	if e := s.db.Update(func(tx *bolt.Tx) error {
		z, e := zoneBucket(tx.Bucket(liveBucket), mustZone(t, "Demo000000000000", "abc"))
		if e != nil {
			return e
		}
		rows := zoneRecords(z)
		ops := zoneOperations(z)
		for i := 0; i < 200; i++ {
			k := []byte(fmt.Sprintf("%04d", i))
			if e = rows.Put(k, []byte("value")); e != nil {
				return e
			}
		}
		if e = ops.Put([]byte("retry"), []byte("keep")); e != nil {
			return e
		}
		c := rows.Cursor()
		k, _ := c.Seek([]byte("0099"))
		if string(k) != "0099" {
			t.Fatal(string(k))
		}
		k, _ = c.Next()
		if string(k) != "0100" {
			t.Fatal(string(k))
		}
		if e = clearZoneRecords(z); e != nil {
			return e
		}
		k, _ = rows.Cursor().First()
		if k != nil {
			t.Fatal("records left")
		}
		if !bytes.Equal(ops.Get([]byte("retry")), []byte("keep")) {
			t.Fatal("receipt removed")
		}
		return nil
	}); e != nil {
		t.Fatal(e)
	}
}
func TestFlatZoneOptionPersists(t *testing.T) {
	p := filepath.Join(t.TempDir(), "flat.db")
	s, e := OpenWithOptions(p, "D", "test", 1<<26, Options{})
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	if e = s.db.View(func(tx *bolt.Tx) error {
		if !bytes.Equal(tx.Bucket(metaBucket).Get(storageFormatKey), storageFormat) {
			t.Fatal("option not durable")
		}
		return nil
	}); e != nil {
		t.Fatal(e)
	}
}

func mustZone(t testing.TB, collection, location string) protocol.ZoneKey {
	t.Helper()
	z, e := protocol.NewZoneKey(collection, location)
	if e != nil {
		t.Fatal(e)
	}
	return z
}
