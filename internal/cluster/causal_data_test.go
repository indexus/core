package cluster

import (
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
	bolt "go.etcd.io/bbolt"
)

func TestBatchedAppliesKeepReceiptsAndContiguousHistory(t *testing.T) {
	path := filepath.Join(t.TempDir(), "batch.db")
	store, err := OpenDataWithOptions(path, "D", "test", 1<<26, DataOptions{NoSync: true, BatchWrites: true, BatchSize: 64, BatchDelay: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	holder, err := store.CausalHolder("D")
	if err != nil {
		t.Fatal(err)
	}
	root := protocol.VNodeDescriptor{Name: "D", ID: protocol.ID{1}}
	if err = store.InitCausal(root, causal.Genesis{Cluster: "test", Holder: holder}); err != nil {
		t.Fatal(err)
	}
	const writes = 64
	var wg sync.WaitGroup
	errs := make(chan error, writes+3)
	for i := 0; i < writes; i++ {
		wg.Go(func() {
			record := Record{Collection: "demo", Location: "aa", ID: fmt.Sprintf("row-%d", i)}
			_, _, e := store.Apply(0, fmt.Sprintf("request-%d", i), record)
			errs <- e
		})
	}
	wg.Go(func() {
		_, _, e := store.Apply(0, "", Record{Collection: "demo", Location: "aa", ID: "invalid"})
		errs <- e
	})
	for i := range 2 {
		wg.Go(func() {
			_, _, e := store.Apply(0, "conflicting-request", Record{Collection: "demo", Location: "aa", ID: fmt.Sprintf("conflict-%d", i)})
			errs <- e
		})
	}
	wg.Wait()
	close(errs)
	failures := 0
	for err := range errs {
		if err != nil {
			failures++
		}
	}
	if failures != 2 {
		t.Fatalf("failures=%d want empty request and one conflicting callback", failures)
	}
	zone, _ := recordZone(Record{Collection: "demo", Location: "aa", ID: "probe"})
	snapshot, err := store.Snapshot(zone)
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Seq != writes+1 || len(snapshot.Records) != writes+1 || len(snapshot.Requests) != writes+1 {
		t.Fatalf("batch lost atomic history: seq=%d records=%d requests=%d", snapshot.Seq, len(snapshot.Records), len(snapshot.Requests))
	}
	assertStoredUsage(t, store)
	if _, _, err = store.Apply(0, "replace-row", Record{Collection: "demo", Location: "aa", ID: "row-0", Metrics: []float64{1, 2, 3}}); err != nil {
		t.Fatal(err)
	}
	assertStoredUsage(t, store)
	if err = store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = OpenData(path, "D", "test", 1<<26)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	for i := 0; i < writes; i++ {
		record := Record{Collection: "demo", Location: "aa", ID: fmt.Sprintf("row-%d", i)}
		mutation, applied, e := store.Apply(0, fmt.Sprintf("request-%d", i), record)
		if e != nil || applied || mutation.Seq == 0 {
			t.Fatalf("receipt %d not replayable: mutation=%+v applied=%v err=%v", i, mutation, applied, e)
		}
	}
}

func assertStoredUsage(t *testing.T, store *DataStore) {
	t.Helper()
	err := store.db.View(func(tx *bolt.Tx) error {
		stored, err := storedDataUsage(tx)
		if err != nil {
			return err
		}
		actual, err := dataUsage(tx)
		if err != nil {
			return err
		}
		if stored != actual {
			t.Fatalf("incremental usage=%+v scanned=%+v", stored, actual)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestNewZoneRegistrationKeepsCachedControlImmutable(t *testing.T) {
	store, err := OpenDataWithOptions(filepath.Join(t.TempDir(), "zones.db"), "D", "test", 1<<26, DataOptions{NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	holder, err := store.CausalHolder("D")
	if err != nil {
		t.Fatal(err)
	}
	g := causal.Genesis{Cluster: "test", Holder: holder}
	if err := store.InitCausal(protocol.VNodeDescriptor{Name: "D", ID: protocol.ID{1}}, g); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CaptureCausal("warm", g.Token(), causal.Holder{VNode: "J", Host: "J", Storage: "disk-j"}, causal.Region{}); err != nil {
		t.Fatal(err)
	}
	_, err = store.CausalRouting()
	if err != nil {
		t.Fatal(err)
	}
	before := store.causalCache.Load().state
	record := Record{Collection: "0AABCDEFGH123456", Location: "W000000000000000", ID: "new-zone"}
	zone, err := recordZone(record)
	if err != nil {
		t.Fatal(err)
	}
	injected := errors.New("rollback registration")
	err = store.db.Update(func(tx *bolt.Tx) error {
		if err := store.noteMigrationZone(tx, zone); err != nil {
			return err
		}
		return injected
	})
	if !errors.Is(err, injected) {
		t.Fatalf("rollback: %v", err)
	}
	if _, ok := before.Transfers["warm"].Zones[sealKey(zone)]; ok {
		t.Fatal("rollback mutated the cached snapshot")
	}
	after, err := store.CausalState()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := after.Transfers["warm"].Zones[sealKey(zone)]; ok {
		t.Fatal("rollback persisted the registration")
	}
	if _, applied, err := store.Apply(0, "new-zone", record); err != nil || !applied {
		t.Fatalf("apply: %v applied=%v", err, applied)
	}
	after, err = store.CausalState()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := after.Transfers["warm"].Zones[sealKey(zone)]; !ok {
		t.Fatal("committed new zone was not registered with the warm handoff")
	}
	if _, ok := before.Transfers["warm"].Zones[sealKey(zone)]; ok {
		t.Fatal("commit mutated a previously returned control snapshot")
	}
}

func TestDefaultDataUsesDurableGroupCommit(t *testing.T) {
	store, err := OpenData(filepath.Join(t.TempDir(), "default.db"), "D", "test", 1<<26)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if store.writes == nil || store.db.NoSync || store.db.NoGrowSync || store.db.MaxBatchSize != 256 || store.db.MaxBatchDelay != 2*time.Millisecond {
		t.Fatal("default storage must batch writes without disabling disk synchronization")
	}
}

func TestCausalAuthorityDiskFenceRestartAndReplay(t *testing.T) {
	sp, tp := filepath.Join(t.TempDir(), "s.db"), filepath.Join(t.TempDir(), "t.db")
	source, target := openTestData(t, sp, "D"), openTestData(t, tp, "J")
	defer func() { source.Close(); target.Close() }()
	sh, _ := source.CausalHolder("source")
	th, _ := target.CausalHolder("target")
	root := protocol.VNodeDescriptor{Name: "D", ID: protocol.ID{1}}
	added := protocol.VNodeDescriptor{Name: "J", ID: protocol.ID{128}}
	genesis := causal.Genesis{Cluster: "test", Holder: sh}
	for _, store := range []*DataStore{source, target} {
		if err := store.InitCausal(root, genesis); err != nil {
			t.Fatal(err)
		}
	}
	record := Record{Collection: "demo", Location: "aa", ID: "one", Metrics: []float64{1}}
	// Whole-space transfer isolates disk fencing from geometry (tested separately).
	region := causal.Region{}
	mutation, err := source.Write(0, "put", record)
	if err != nil {
		t.Fatal(err)
	}
	offer, err := source.PrepareCausal("transfer", genesis.Token(), th, region)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = source.Write(0, "frozen", record); !errors.Is(err, ErrFrozen) {
		t.Fatalf("freeze: %v", err)
	}
	if err = source.Close(); err != nil {
		t.Fatal(err)
	}
	source = openTestData(t, sp, "D")
	if _, err = source.Write(0, "frozen-restart", record); !errors.Is(err, ErrFrozen) {
		t.Fatalf("restart: %v", err)
	}
	if err = target.StageCausal(offer); err != nil {
		t.Fatal(err)
	}
	if err = emitAllZoneTransfers(source, "transfer"); err != nil {
		t.Fatal(err)
	}
	cert, err := source.EmitCausal("transfer")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = source.Write(0, "old-holder", record); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("old holder ACK: %v", err)
	}
	if _, err = source.PrepareCausal("fork", genesis.Token(), th, region); err == nil {
		t.Fatal("forked authority")
	}
	if err = target.InstallCausal(cert); err != nil {
		t.Fatal(err)
	}
	if _, err = target.Write(0, "shadow", record); !errors.Is(err, ErrNotReady) {
		t.Fatalf("shadow ACK: %v", err)
	}
	// Activation uses the original identities; the whole-space proof covers its cell.
	state, _ := target.CausalState()
	added = protocol.VNodeDescriptor{Name: "J", ID: protocol.ID{128}}
	activation := causal.ActivationRecord{VNode: added, Holder: th, Op: causal.Dot{Actor: th.Storage, Sequence: 1}, Proof: []causal.Token{{Certificate: cert.Digest(), Index: 0}}}
	if err = target.MergeCausal(causal.TopologyDelta{Activations: []causal.ActivationRecord{activation}}); err != nil {
		t.Fatal(err)
	}
	if err = target.Close(); err != nil {
		t.Fatal(err)
	}
	target = openTestData(t, tp, "J")
	replay, err := target.Write(0, "put", record)
	if err != nil || replay.Seq != mutation.Seq {
		t.Fatalf("receipt restart: %v", err)
	}
	if err = source.CompleteCausal("transfer"); err != nil {
		t.Fatal(err)
	}
	if err = source.CompleteCausal("transfer"); err != nil {
		t.Fatal(err)
	}
	if err = target.InstallCausal(cert); err != nil {
		t.Fatal(err)
	}
	if err = target.Reconcile(&State{Cluster: state.Genesis.Cluster}); err == nil {
		t.Fatal("quorum reconcile crossed protocol boundary")
	}
	missing := openTestData(t, filepath.Join(t.TempDir(), "lost.db"), "D")
	defer missing.Close()
	if err = missing.InitCausal(state.Root, genesis); !errors.Is(err, ErrMissingData) {
		t.Fatalf("empty disk reacquired root: %v", err)
	}
}
