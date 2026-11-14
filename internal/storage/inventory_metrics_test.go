package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/indexus/go-indexus-core/internal/protocol"
	bolt "go.etcd.io/bbolt"
	"reflect"
	"testing"
)

func TestWalkInventoryMetricsMatchesSnapshotAndStopsOnError(t *testing.T) {
	s, _ := routingStore(t)
	for i, record := range []Record{
		{Collection: "Demo000000000000", Location: "aa", ID: "z", Metrics: []float64{1, 2}, Payload: json.RawMessage(`{"nested":[1,{"name":"roof"}]}`)},
		{Collection: "Demo000000000000", Location: "aa", ID: "a", Metrics: []float64{-3}},
		{Collection: "Demo000000000000", Location: "ab", ID: "deleted", Deleted: true, Metrics: []float64{99}},
		{Collection: "Other00000000001", Location: "a", ID: "same", Metrics: []float64{}},
	} {
		if _, _, _, err := s.ApplyRecord(fmt.Sprint(i), record); err != nil {
			t.Fatal(err)
		}
	}
	snapshots, err := s.Inventory(false)
	if err != nil {
		t.Fatal(err)
	}
	var want []ZoneMetrics
	for _, snap := range snapshots {
		row := ZoneMetrics{Zone: snap.Zone, Seq: snap.Seq}
		for _, r := range snap.Records {
			row.Records = append(row.Records, RecordMetrics{ID: r.ID, Metrics: r.Metrics, Deleted: r.Deleted})
		}
		want = append(want, row)
	}
	var got []ZoneMetrics
	if err = s.WalkInventoryMetricsContext(context.Background(), func(row ZoneMetrics) error { got = append(got, row); return nil }); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("projection changed data: got=%+v want=%+v", got, want)
	}
	stop := errors.New("stop visitor")
	calls := 0
	if err = s.WalkInventoryMetricsContext(context.Background(), func(ZoneMetrics) error { calls++; return stop }); !errors.Is(err, stop) || calls != 1 {
		t.Fatalf("visitor error ignored: %v %d", err, calls)
	}
	ctx, cancel := context.WithCancel(context.Background())
	calls = 0
	err = s.WalkInventoryMetricsContext(ctx, func(ZoneMetrics) error { calls++; cancel(); return nil })
	if !errors.Is(err, context.Canceled) || calls != 1 {
		t.Fatalf("cancel ignored: %v %d", err, calls)
	}
	calls = 0
	err = s.WalkInventoryMetricsContext(ctx, func(ZoneMetrics) error { calls++; return nil })
	if !errors.Is(err, context.Canceled) || calls != 0 {
		t.Fatal("already-cancelled scan visited rows")
	}
}

func TestPlanningTotalsCacheTracksCommittedVersionAndRejectsMissingIndex(t *testing.T) {
	t.Setenv("INDEXUS_STORAGE_ENGINE", EngineBbolt) // the zonelog engine counts from rows, with no index to miss
	s, _ := routingStore(t)
	write := func(id string) {
		t.Helper()
		if _, _, _, err := s.ApplyRecord(id, Record{Collection: "Demo000000000000", Location: "a" + id, ID: id, Metrics: []float64{1}}); err != nil {
			t.Fatal(err)
		}
	}
	write("a")
	first, err := s.PlanningTotals()
	if err != nil {
		t.Fatal(err)
	}
	cached := s.planningTotalsCache.Load()
	for i := 0; i < 10; i++ {
		got, err := s.PlanningTotals()
		if err != nil || got != first || s.planningTotalsCache.Load() != cached {
			t.Fatalf("idle cache changed: %+v %v", got, err)
		}
	}
	stop := errors.New("rollback")
	if err = s.db.Update(func(tx *bolt.Tx) error {
		zone, _ := protocol.NewZoneKey("Demo000000000000", "ab")
		if _, err := zoneBucket(tx.Bucket(liveBucket), zone); err != nil {
			return err
		}
		return stop
	}); !errors.Is(err, stop) {
		t.Fatal(err)
	}
	got, err := s.PlanningTotals()
	if err != nil || got != first || s.planningTotalsCache.Load() != cached {
		t.Fatal("rollback invalidated committed totals", got, err)
	}
	write("b")
	next, err := s.PlanningTotals()
	if err != nil || next.Items != first.Items+1 || next.Zones != first.Zones+1 || s.planningTotalsCache.Load() == cached {
		t.Fatal("commit reused stale totals", next, err)
	}
	// Counters are maintained atomically. Missing index data is an integrity
	// failure, not an invitation to scan and rewrite a database during a read.
	if err = s.db.Update(func(tx *bolt.Tx) error { return tx.Bucket(metaBucket).DeleteBucket(planningStatsBucket) }); err != nil {
		t.Fatal(err)
	}
	if _, err = s.PlanningTotals(); !errors.Is(err, ErrNotReady) {
		t.Fatalf("missing counters silently repaired: %v", err)
	}
	if _, _, _, err = s.ApplyRecord("after-index-loss", Record{Collection: "Demo000000000000", Location: "aa", ID: "a"}); !errors.Is(err, ErrNotReady) {
		t.Fatalf("write silently rebuilt missing counters: %v", err)
	}
	if err = s.db.View(func(tx *bolt.Tx) error {
		if tx.Bucket(metaBucket).Bucket(planningStatsBucket) != nil {
			t.Fatal("read recreated missing index")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
