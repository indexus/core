package cluster

import (
	"errors"
	"fmt"
	"path/filepath"
	"testing"
)

func openTestData(t *testing.T, path, node string) *DataStore {
	t.Helper()
	s, err := OpenData(path, node, "test", 1<<24)
	if err != nil {
		t.Fatal(err)
	}
	return s
}
func TestDurableHandoffSurvivesRestartAndDuplicateDelivery(t *testing.T) {
	state, begin, _ := proposal(t)
	sourcePath, targetPath := filepath.Join(t.TempDir(), "source.db"), filepath.Join(t.TempDir(), "target.db")
	source := openTestData(t, sourcePath, "donor")
	target := openTestData(t, targetPath, "target")
	defer func() { source.Close(); target.Close() }()
	if err := source.Reconcile(&state); err != nil {
		t.Fatal(err)
	}
	if err := target.Reconcile(&state); err != nil {
		t.Fatal(err)
	}
	record := Record{Collection: "demo", Location: "aa", ID: "x", Metrics: []float64{1}}
	first, err := source.Write(1, "put-1", record)
	if err != nil {
		t.Fatal(err)
	}
	z, err := recordZone(record)
	if err != nil {
		t.Fatal(err)
	}
	snap, err := source.Snapshot(z)
	if err != nil {
		t.Fatal(err)
	}
	if err := state.apply(begin); err != nil {
		t.Fatal(err)
	}
	if err := target.Stage(begin.ID, "donor", snap); err != nil {
		t.Fatal(err)
	}
	if err := target.Mirror(begin.ID, z, []Mutation{first}); err != nil {
		t.Fatalf("snapshot overlap retry: %v", err)
	}
	record.Metrics = []float64{2}
	if _, err := source.Write(1, "put-2", record); err != nil {
		t.Fatal(err)
	}
	record.Deleted = true
	if _, err := source.Write(1, "delete-3", record); err != nil {
		t.Fatal(err)
	}
	fence, err := source.Freeze(begin.ID, begin.Plan.BaseDigest)
	if err != nil {
		t.Fatal(err)
	}
	if err := state.apply(Command{Cluster: "test", Kind: "fence", ID: begin.ID, Fence: &fence}); err != nil {
		t.Fatal(err)
	}
	if err := source.Close(); err != nil {
		t.Fatal(err)
	}
	source = openTestData(t, sourcePath, "donor")
	if _, err := source.Write(1, "after-freeze", record); !errors.Is(err, ErrFrozen) {
		t.Fatalf("restart reopened frozen owner: %v", err)
	}
	mutations, err := source.Mutations(z, snap.Seq, fence.Zones[0].Seq)
	if err != nil {
		t.Fatal(err)
	}
	if err := target.Mirror(begin.ID, z, mutations[1:]); !errors.Is(err, ErrSequence) {
		t.Fatalf("accepted hole: %v", err)
	}
	if err := target.Mirror(begin.ID, z, mutations); err != nil {
		t.Fatal(err)
	}
	if err := target.Mirror(begin.ID, z, mutations); err != nil {
		t.Fatalf("replay changed state: %v", err)
	}
	receipt, err := target.Certify(begin.ID, "donor", fence.Zones[0])
	if err != nil {
		t.Fatal(err)
	}
	if err := target.Close(); err != nil {
		t.Fatal(err)
	}
	target = openTestData(t, targetPath, "target")
	if err := state.apply(Command{Cluster: "test", Kind: "receipt", ID: begin.ID, Receipt: &receipt}); err != nil {
		t.Fatal(err)
	}
	if err := state.apply(Command{Cluster: "test", Kind: "commit", ID: begin.ID}); err != nil {
		t.Fatal(err)
	}
	if err := source.Reconcile(&state); err != nil {
		t.Fatal(err)
	}
	if err := target.Reconcile(&state); err != nil {
		t.Fatal(err)
	}
	if _, err := target.Prepare(begin.ID, "donor", []DataSnapshot{snap}); !errors.Is(err, ErrConflict) {
		t.Fatalf("delayed preparation recreated committed staging: %v", err)
	}
	if err := target.Close(); err != nil {
		t.Fatal(err)
	}
	target = openTestData(t, targetPath, "target")
	retry, err := target.Write(2, "put-1", first.Record)
	if err != nil {
		t.Fatal(err)
	}
	if retry.Seq != first.Seq {
		t.Fatal("duplicate client operation got a new sequence")
	}
	final, err := target.Snapshot(z)
	if err != nil {
		t.Fatal(err)
	}
	if len(final.Records) != 1 || !final.Records[0].Deleted || final.Seq != 3 {
		t.Fatalf("lost delete or resurrected retry: %+v", final)
	}
	old, err := source.Snapshot(z)
	if err != nil {
		t.Fatal(err)
	}
	if len(old.Records) != 0 {
		t.Fatal("durably fenced residual not collected")
	}
	if _, err := source.Write(1, "stale-owner", record); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("stale generation accepted: %v", err)
	}
}

func TestAbortRequiresCommittedDecisionToUnfreeze(t *testing.T) {
	state, begin, _ := proposal(t)
	source := openTestData(t, filepath.Join(t.TempDir(), "source.db"), "donor")
	defer source.Close()
	if err := source.Reconcile(&state); err != nil {
		t.Fatal(err)
	}
	if err := state.apply(begin); err != nil {
		t.Fatal(err)
	}
	if _, err := source.Freeze(begin.ID, begin.Plan.BaseDigest); err != nil {
		t.Fatal(err)
	}
	if err := source.Reconcile(&state); err != nil {
		t.Fatal(err)
	}
	if id, err := source.Frozen(); err != nil || id != begin.ID {
		t.Fatal("pending intent lost its fence")
	}
	if err := state.apply(Command{Cluster: "test", Kind: "abort", ID: begin.ID}); err != nil {
		t.Fatal(err)
	}
	if err := source.Reconcile(&state); err != nil {
		t.Fatal(err)
	}
	if id, err := source.Frozen(); err != nil || id != "" {
		t.Fatal("committed abort did not release fence")
	}
}

func TestMissingActiveDiskFailsClosed(t *testing.T) {
	state, begin, _ := proposal(t)
	if err := state.apply(begin); err != nil {
		t.Fatal(err)
	}
	f := Fence{Node: "donor", BaseDigest: begin.Plan.BaseDigest}
	if err := state.apply(Command{Cluster: "test", Kind: "fence", ID: begin.ID, Fence: &f}); err != nil {
		t.Fatal(err)
	}
	if err := state.apply(Command{Cluster: "test", Kind: "commit", ID: begin.ID}); err != nil {
		t.Fatal(err)
	}
	store := openTestData(t, filepath.Join(t.TempDir(), "missing.db"), "target")
	defer store.Close()
	if err := store.Reconcile(&state); !errors.Is(err, ErrMissingData) {
		t.Fatalf("silently replaced active data: %v", err)
	}
}

func TestCapacityIncludesRetryHistoryAndRollsBackRejectedWrite(t *testing.T) {
	state, _, _ := proposal(t)
	store, err := OpenData(filepath.Join(t.TempDir(), "bounded.db"), "donor", "test", 4096)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := store.Reconcile(&state); err != nil {
		t.Fatal(err)
	}
	record := Record{Collection: "demo", Location: "aa", ID: "same-row"}
	accepted := uint64(0)
	for i := 0; i < 100; i++ {
		request := fmt.Sprintf("request-%d", i)
		m, err := store.Write(1, request, record)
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

func TestReadyReceiverReservesActivationFootprint(t *testing.T) {
	state, begin, _ := proposal(t)
	source := openTestData(t, filepath.Join(t.TempDir(), "source.db"), "donor")
	defer source.Close()
	if err := source.Reconcile(&state); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ {
		_, err := source.Write(1, fmt.Sprintf("put-%d", i), Record{Collection: "demo", Location: "aa", ID: fmt.Sprintf("row-%d", i)})
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := state.apply(begin); err != nil {
		t.Fatal(err)
	}
	fence, err := source.Freeze(begin.ID, begin.Plan.BaseDigest)
	if err != nil {
		t.Fatal(err)
	}
	if err := state.apply(Command{Cluster: "test", Kind: "fence", ID: begin.ID, Fence: &fence}); err != nil {
		t.Fatal(err)
	}
	seal := fence.Zones[0]
	snap, err := source.Snapshot(seal.Zone)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "target.db")
	target := openTestData(t, path, "target")
	if err := target.Reconcile(&state); err != nil {
		t.Fatal(err)
	}
	if err := target.Stage(begin.ID, "donor", snap); err != nil {
		t.Fatal(err)
	}
	receipt, err := target.Certify(begin.ID, "donor", seal)
	if err != nil {
		t.Fatal(err)
	}
	_, usage, err := target.CapacityUsage()
	if err != nil {
		t.Fatal(err)
	}
	if usage.ReservedIncoming == 0 {
		t.Fatal("readiness omitted activation replay-ledger bytes")
	}
	if err := target.Close(); err != nil {
		t.Fatal(err)
	}
	// Reopen with exactly the already admitted footprint, no hidden headroom.
	target, err = OpenData(path, "target", "test", usage.PhysicalLoad())
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close()
	if err := state.apply(Command{Cluster: "test", Kind: "receipt", ID: begin.ID, Receipt: &receipt}); err != nil {
		t.Fatal(err)
	}
	if err := state.apply(Command{Cluster: "test", Kind: "commit", ID: begin.ID}); err != nil {
		t.Fatal(err)
	}
	if err := target.Reconcile(&state); err != nil {
		t.Fatalf("ready receiver could not activate at admitted capacity: %v", err)
	}
	_, after, err := target.CapacityUsage()
	if err != nil || after.ReservedIncoming != 0 || after.PhysicalLoad() > usage.PhysicalLoad() {
		t.Fatalf("activation accounting: %+v %v", after, err)
	}
}

func TestPrepareBatchRollsBackAndRetainsRetryProgress(t *testing.T) {
	state, _, _ := proposal(t)
	source := openTestData(t, filepath.Join(t.TempDir(), "source.db"), "donor")
	defer source.Close()
	target := openTestData(t, filepath.Join(t.TempDir(), "target.db"), "target")
	defer target.Close()
	if err := source.Reconcile(&state); err != nil {
		t.Fatal(err)
	}
	for i, loc := range []string{"aa", "ab"} {
		if _, err := source.Write(1, fmt.Sprint(i), Record{Collection: "demo", Location: loc, ID: "x"}); err != nil {
			t.Fatal(err)
		}
	}
	snaps, err := source.Inventory(true)
	if err != nil {
		t.Fatal(err)
	}
	broken := append([]DataSnapshot(nil), snaps...)
	broken[1].Zone.Collection = "other" // payload no longer matches its zone
	if _, err := target.Prepare("tx", "donor", broken); err == nil {
		t.Fatal("invalid batch accepted")
	}
	if _, err := target.Progress("tx", snaps[0].Zone); !errors.Is(err, ErrNotReady) {
		t.Fatalf("partial batch persisted: %v", err)
	}
	target.capacity = 1
	if _, err := target.Prepare("tx", "donor", snaps); !errors.Is(err, ErrDataCapacity) {
		t.Fatalf("capacity: %v", err)
	}
	if _, err := target.Progress("tx", snaps[0].Zone); !errors.Is(err, ErrNotReady) {
		t.Fatalf("capacity rollback: %v", err)
	}
	target.capacity = 1 << 24
	if _, err := target.Prepare("tx", "donor", snaps); err != nil {
		t.Fatal(err)
	}
	z := snaps[0].Zone
	m, err := source.Write(1, "next", Record{Collection: z.Collection, Location: z.Location, ID: "x", Metrics: []float64{2}})
	if err != nil {
		t.Fatal(err)
	}
	if err := target.Mirror("tx", z, []Mutation{m}); err != nil {
		t.Fatal(err)
	}
	progress, err := target.Prepare("tx", "donor", snaps)
	if err != nil || progress[sealKey(z)] != m.Seq {
		t.Fatalf("retry reset mirror progress: %v %v", progress, err)
	}
	latest, err := source.Inventory(true)
	if err != nil {
		t.Fatal(err)
	}
	var seals []ZoneSeal
	for _, snap := range latest {
		seal, err := snap.Seal()
		if err != nil {
			t.Fatal(err)
		}
		seals = append(seals, seal)
	}
	badSeals := append([]ZoneSeal(nil), seals...)
	badSeals[1].Seq++
	if receipts, err := target.CertifyBatch("tx", "donor", badSeals); err == nil || receipts != nil {
		t.Fatal("partial batch certified")
	}
	// A rolled-back certification must leave the first zone mirrorable.
	m, err = source.Write(1, "later", Record{Collection: z.Collection, Location: z.Location, ID: "x", Metrics: []float64{3}})
	if err != nil {
		t.Fatal(err)
	}
	if err := target.Mirror("tx", z, []Mutation{m}); err != nil {
		t.Fatalf("failed batch sealed first zone: %v", err)
	}
}

func TestDelayedControlCannotRecreateAbortedTransfer(t *testing.T) {
	state, begin, _ := proposal(t)
	path := filepath.Join(t.TempDir(), "source.db")
	source := openTestData(t, path, "donor")
	defer func() { source.Close() }()
	if err := source.Reconcile(&state); err != nil {
		t.Fatal(err)
	}
	r := Record{Collection: "demo", Location: "aa", ID: "x"}
	if _, err := source.Write(1, "put", r); err != nil {
		t.Fatal(err)
	}
	z, _ := recordZone(r)
	snap, err := source.Snapshot(z)
	if err != nil {
		t.Fatal(err)
	}
	if err := state.apply(begin); err != nil {
		t.Fatal(err)
	}
	if err := state.apply(Command{Kind: "abort", Cluster: "test", ID: begin.ID}); err != nil {
		t.Fatal(err)
	}
	if err := source.Reconcile(&state); err != nil {
		t.Fatal(err)
	}
	if err := source.Close(); err != nil {
		t.Fatal(err)
	}
	source = openTestData(t, path, "donor")
	if _, err := source.Prepare(begin.ID, "donor", []DataSnapshot{snap}); !errors.Is(err, ErrAborted) {
		t.Fatalf("delayed prepare: %v", err)
	}
	if err := source.Stage(begin.ID, "donor", snap); !errors.Is(err, ErrAborted) {
		t.Fatalf("delayed stage: %v", err)
	}
	if _, err := source.Freeze(begin.ID, begin.Plan.BaseDigest); !errors.Is(err, ErrAborted) {
		t.Fatalf("delayed freeze: %v", err)
	}
	if _, err := source.Write(1, "after-abort", r); err != nil {
		t.Fatalf("aborted operation refroze source: %v", err)
	}
}
