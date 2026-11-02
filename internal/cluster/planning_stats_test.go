package cluster

import (
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"reflect"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
	bolt "go.etcd.io/bbolt"
)

func newPlanningStore(t testing.TB, path, name string) (*DataStore, causal.Holder) {
	t.Helper()
	s, err := OpenDataWithOptions(path, name, "planning", 1<<28, DataOptions{NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	holder, err := s.CausalHolder(name)
	if err != nil {
		t.Fatal(err)
	}
	return s, holder
}

func assertPlanningParity(t testing.TB, s *DataStore) []ZonePlanningStats {
	t.Helper()
	want := map[protocol.ZoneKey]ZonePlanningStats{}
	rows, err := s.Inventory(true)
	if err != nil {
		t.Fatal(err)
	}
	for _, snap := range rows {
		seal, err := snap.Seal()
		if err != nil {
			t.Fatal(err)
		}
		want[snap.Zone] = ZonePlanningStats{Zone: snap.Zone, Items: seal.Items, Bytes: seal.Bytes}
	}
	got, err := s.PlanningStats()
	if err != nil {
		t.Fatal(err)
	}
	actual := map[protocol.ZoneKey]ZonePlanningStats{}
	for _, row := range got {
		if _, duplicate := actual[row.Zone]; duplicate {
			t.Fatalf("duplicate planning zone %+v", row.Zone)
		}
		actual[row.Zone] = row
	}
	if !reflect.DeepEqual(actual, want) {
		t.Fatalf("planning counters differ from independent snapshot seals:\ngot=%+v\nwant=%+v", actual, want)
	}
	return got
}

func TestPlanningStatsTrackMutationsReceiptsAndReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stats.db")
	s, holder := newPlanningStore(t, path, "D")
	defer func() { s.Close() }()
	if err := s.InitCausal(protocol.VNodeDescriptor{Name: "D", ID: protocol.ID{1}}, causal.Genesis{Cluster: "planning", Holder: holder}); err != nil {
		t.Fatal(err)
	}
	// These canonical paths deliberately have the same geometric ID.
	parent, err := protocol.NewZoneKey("0000000000000001", "a")
	if err != nil {
		t.Fatal(err)
	}
	child, err := protocol.NewZoneKey(parent.Collection, "a0")
	if err != nil || parent.ID != child.ID {
		t.Fatalf("coincident-zone fixture: %+v %+v %v", parent, child, err)
	}
	operations := []Record{
		{Collection: parent.Collection, Location: parent.Location, ID: "same-id", Metrics: nil},
		{Collection: child.Collection, Location: child.Location, ID: "same-id", Metrics: []float64{}},
		{Collection: "other", Location: parent.Location, ID: "same-id", Metrics: []float64{math.Copysign(0, -1), 0.125, 1e20}},
		{Collection: parent.Collection, Location: parent.Location, ID: "same-id", Metrics: []float64{7, 9}},
		{Collection: parent.Collection, Location: parent.Location, ID: "same-id", Deleted: true},
		{Collection: parent.Collection, Location: parent.Location, ID: "already-deleted", Deleted: true},
		{Collection: parent.Collection, Location: parent.Location, ID: "same-id", Metrics: []float64{3}},
	}
	for i, record := range operations {
		request := fmt.Sprintf("request-%d", i)
		if _, _, applied, err := s.ApplyRecord(0, request, record); err != nil || !applied {
			t.Fatalf("apply %d: applied=%v err=%v", i, applied, err)
		}
		before := assertPlanningParity(t, s)
		if _, _, applied, err := s.ApplyRecord(0, request, record); err != nil || applied {
			t.Fatalf("receipt retry %d: applied=%v err=%v", i, applied, err)
		}
		if after := assertPlanningParity(t, s); !reflect.DeepEqual(before, after) {
			t.Fatal("receipt retry changed planning counters")
		}
		assertStoredUsage(t, s)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = OpenData(path, "D", "planning", 1<<28)
	if err != nil {
		t.Fatal(err)
	}
	assertPlanningParity(t, s)

	// Existing development disks without an index rebuild once, including a
	// certified empty zone whose arrays Seal encodes as null.
	empty, _ := protocol.NewZoneKey("empty", "@")
	if err := s.db.Update(func(tx *bolt.Tx) error {
		if err := tx.Bucket(metaBucket).DeleteBucket(planningStatsBucket); err != nil {
			return err
		}
		if _, err := zoneBucket(tx.Bucket(liveBucket), empty); err != nil {
			return err
		}
		return s.checkCapacity(tx)
	}); err != nil {
		t.Fatal(err)
	}
	assertPlanningParity(t, s)
	if err := s.db.View(func(tx *bolt.Tx) error {
		if tx.Bucket(metaBucket).Bucket(planningStatsBucket).Stats().KeyN != 4 {
			t.Fatal("missing counters were not persisted")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestPlanningStatsRollbackDoesNotPublishDerivedChanges(t *testing.T) {
	s, holder := newPlanningStore(t, filepath.Join(t.TempDir(), "rollback.db"), "D")
	defer s.Close()
	if err := s.InitCausal(protocol.VNodeDescriptor{Name: "D", ID: protocol.ID{1}}, causal.Genesis{Cluster: "planning", Holder: holder}); err != nil {
		t.Fatal(err)
	}
	r := Record{Collection: "demo", Location: "aa", ID: "row", Metrics: []float64{1}}
	if _, _, _, err := s.ApplyRecord(0, "seed", r); err != nil {
		t.Fatal(err)
	}
	before := assertPlanningParity(t, s)
	_, used, err := s.CapacityUsage()
	if err != nil {
		t.Fatal(err)
	}
	capacity := s.capacity
	s.capacity = used.PhysicalLoad() + 128
	r.Metrics = make([]float64, 1000)
	if _, _, applied, err := s.ApplyRecord(0, "refused", r); !errors.Is(err, ErrDataCapacity) || applied {
		t.Fatalf("capacity refusal: applied=%v err=%v", applied, err)
	}
	s.capacity = capacity
	if after := assertPlanningParity(t, s); !reflect.DeepEqual(before, after) {
		t.Fatal("capacity rollback changed planning counters")
	}
	assertStoredUsage(t, s)
	injected := errors.New("rollback planning index")
	zone, _ := recordZone(r)
	err = s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(liveBucket).Bucket(zoneBytes(zone))
		c, ok, err := cachedPlanningCounters(tx, zoneBytes(zone), b)
		if err != nil || !ok {
			return fmt.Errorf("missing original counters: %v", err)
		}
		c.live = 0
		if err := putPlanningCounters(tx, zoneBytes(zone), c); err != nil {
			return err
		}
		return injected
	})
	if !errors.Is(err, injected) {
		t.Fatal(err)
	}
	if after := assertPlanningParity(t, s); !reflect.DeepEqual(before, after) {
		t.Fatal("rolled-back metadata escaped its transaction")
	}
}

func TestPlanningStatsBatchFailureKeepsSuccessfulSiblings(t *testing.T) {
	s, err := OpenDataWithOptions(filepath.Join(t.TempDir(), "batch.db"), "D", "planning", 1<<17, DataOptions{NoSync: true, BatchWrites: true, BatchSize: 16, BatchDelay: 10 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	holder, err := s.CausalHolder("D")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.InitCausal(protocol.VNodeDescriptor{Name: "D", ID: protocol.ID{1}}, causal.Genesis{Cluster: "planning", Holder: holder}); err != nil {
		t.Fatal(err)
	}
	const good = 8
	start := make(chan struct{})
	results := make(chan error, good+1)
	var workers sync.WaitGroup
	for i := range good {
		workers.Go(func() {
			<-start
			_, _, applied, err := s.ApplyRecord(0, fmt.Sprintf("good-%d", i), Record{Collection: "demo", Location: "aa", ID: fmt.Sprint(i), Metrics: []float64{1}})
			if err == nil && !applied {
				err = fmt.Errorf("new request %d was not applied", i)
			}
			results <- err
		})
	}
	workers.Go(func() {
		<-start
		_, _, applied, err := s.ApplyRecord(0, "bad", Record{Collection: "demo", Location: "ab", ID: "too-large", Metrics: make([]float64, 100000)})
		if !errors.Is(err, ErrDataCapacity) || applied {
			results <- fmt.Errorf("expected capacity refusal, applied=%v err=%v", applied, err)
			return
		}
		results <- nil
	})
	close(start)
	workers.Wait()
	close(results)
	for err := range results {
		if err != nil {
			t.Fatal(err)
		}
	}
	got := assertPlanningParity(t, s)
	if len(got) != 1 || got[0].Items != good {
		t.Fatalf("failed callback leaked counters: %+v", got)
	}
	assertStoredUsage(t, s)
}

func TestPlanningStatsFollowCausalTransferAndReturn(t *testing.T) {
	sp, tp := filepath.Join(t.TempDir(), "source.db"), filepath.Join(t.TempDir(), "target.db")
	source, sh := newPlanningStore(t, sp, "D")
	target, th := newPlanningStore(t, tp, "J")
	defer func() { source.Close(); target.Close() }()
	root := protocol.VNodeDescriptor{Name: "D", ID: protocol.ID{1}}
	g := causal.Genesis{Cluster: "planning", Holder: sh}
	for _, s := range []*DataStore{source, target} {
		if err := s.InitCausal(root, g); err != nil {
			t.Fatal(err)
		}
	}
	for i, location := range []string{"aa", "aa0"} {
		for j := range 3 {
			r := Record{Collection: "demo", Location: location, ID: fmt.Sprintf("row-%d", j), Metrics: []float64{float64(i + j)}}
			if _, _, _, err := source.ApplyRecord(0, fmt.Sprintf("put-%d-%d", i, j), r); err != nil {
				t.Fatal(err)
			}
		}
	}
	assertPlanningParity(t, source)
	move := func(from, to *DataStore, holder causal.Holder, operation string, token causal.Token) causal.Certificate {
		t.Helper()
		offer, err := from.PrepareCausal(operation, token, holder, causal.Region{})
		if err != nil {
			t.Fatalf("%s prepare: %v", operation, err)
		}
		if got := assertPlanningParity(t, from); len(got) != 0 {
			t.Fatal("frozen source exposed writable planning zones")
		}
		if err := to.StageCausal(offer); err != nil {
			t.Fatalf("%s stage: %v", operation, err)
		}
		zones := make([]protocol.ZoneKey, 0, len(offer.Zones))
		for _, state := range offer.Zones {
			zones = append(zones, state.Zone)
		}
		sort.Slice(zones, func(i, j int) bool { return len(zones[i].Location) > len(zones[j].Location) })
		for _, zone := range zones {
			if _, err := from.EmitZoneTransfer(operation, zone); err != nil {
				t.Fatalf("%s emit %v: %v", operation, zone, err)
			}
		}
		cert, err := from.EmitCausal(operation)
		if err != nil {
			t.Fatalf("%s certificate: %v", operation, err)
		}
		if err := to.InstallCausal(cert); err != nil {
			t.Fatalf("%s install: %v", operation, err)
		}
		if err := from.CompleteCausal(operation); err != nil {
			t.Fatalf("%s complete: %v", operation, err)
		}
		return cert
	}
	out := move(source, target, th, "out", g.Token())
	if got := assertPlanningParity(t, target); len(got) != 0 {
		t.Fatal("installed shadow exposed writable planning zones")
	}
	activation := causal.ActivationRecord{VNode: protocol.VNodeDescriptor{Name: "J", ID: protocol.ID{128}}, Holder: th, Op: causal.Dot{Actor: th.Storage, Sequence: 1}, Proof: []causal.Token{{Certificate: out.Digest(), Index: 0}}}
	if err := target.MergeCausal(causal.TopologyDelta{Activations: []causal.ActivationRecord{activation}}); err != nil {
		t.Fatal(err)
	}
	assertPlanningParity(t, target)
	if err := target.Close(); err != nil {
		t.Fatal(err)
	}
	var err error
	target, err = OpenData(tp, "J", "planning", 1<<28)
	if err != nil {
		t.Fatal(err)
	}
	assertPlanningParity(t, target)
	if _, _, _, err := target.ApplyRecord(0, "replace-on-target", Record{Collection: "demo", Location: "aa", ID: "row-0", Deleted: true}); err != nil {
		t.Fatal(err)
	}
	assertPlanningParity(t, target)
	move(target, source, sh, "back", causal.Token{Certificate: out.Digest(), Index: 0})
	assertPlanningParity(t, source)
	assertPlanningParity(t, target)
	assertStoredUsage(t, source)
	assertStoredUsage(t, target)
}

func BenchmarkPlanningStats(b *testing.B) {
	for _, rows := range []int{1024, 8192} {
		b.Run(fmt.Sprint(rows), func(b *testing.B) {
			s, holder := newPlanningStore(b, filepath.Join(b.TempDir(), "stats.db"), "D")
			defer s.Close()
			if err := s.InitCausal(protocol.VNodeDescriptor{Name: "D", ID: protocol.ID{1}}, causal.Genesis{Cluster: "planning", Holder: holder}); err != nil {
				b.Fatal(err)
			}
			for i := range rows {
				if _, _, _, err := s.ApplyRecord(0, fmt.Sprint(i), Record{Collection: "demo", Location: fmt.Sprintf("a%d", i%8), ID: fmt.Sprint(i), Metrics: []float64{1, 2, 3}}); err != nil {
					b.Fatal(err)
				}
			}
			assertPlanningParity(b, s)
			b.Run("counters", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					if _, err := s.PlanningStats(); err != nil {
						b.Fatal(err)
					}
				}
			})
			b.Run("inventory-and-seal", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					inventory, err := s.Inventory(true)
					if err != nil {
						b.Fatal(err)
					}
					for _, snap := range inventory {
						if _, err := snap.Seal(); err != nil {
							b.Fatal(err)
						}
					}
				}
			})
		})
	}
}
