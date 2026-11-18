package storage

import (
	"path/filepath"
	"testing"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
)

// A completed transfer keeps its certificate but drops its per-zone states on
// both sides; delayed per-zone messages of that operation change nothing, the
// receiver's later writes survive them, and only the receiver can write.
func TestCompletedTransferIsCompactedAndLateZoneMessagesAreNoOps(t *testing.T) {
	dir := t.TempDir()
	source := openTestData(t, filepath.Join(dir, "d.db"), "D")
	target := openTestData(t, filepath.Join(dir, "j.db"), "J")
	sh, _ := source.CausalHolder("d")
	th, _ := target.CausalHolder("j")
	root := protocol.VNodeDescriptor{Name: "D", ID: protocol.ID{1}}
	added := protocol.VNodeDescriptor{Name: "J", ID: protocol.ID{128}}
	genesis := causal.Genesis{Cluster: "test", Holder: sh}
	for _, store := range []*Store{source, target} {
		if err := store.InitCausal(root, genesis); err != nil {
			t.Fatal(err)
		}
	}
	record := Record{Collection: "Demo000000000000", Location: "aa", ID: "row", Metrics: []float64{1}}
	if _, err := source.Write("put", record); err != nil {
		t.Fatal(err)
	}
	if _, err := source.CaptureCausal("op", genesis.Token(), th, causal.Region{}); err != nil {
		t.Fatal(err)
	}
	zone, _ := recordZone(record)
	snap, err := source.FreezeZone("op", zone)
	if err != nil {
		t.Fatal(err)
	}
	if err = target.StageZone("op", sh.VNode, snap); err != nil {
		t.Fatal(err)
	}
	zt, err := source.EmitZoneTransfer("op", zone)
	if err != nil {
		t.Fatal(err)
	}
	if err = target.InstallZone("op", zt); err != nil {
		t.Fatal(err)
	}
	activation := causal.ActivationRecord{VNode: added, Holder: th, Op: causal.Dot{Actor: th.Storage, Sequence: 1}, ZoneProof: []causal.ZoneRef{zone}}
	if err = target.MergeCausal(causal.TopologyDelta{ZoneTransfers: []causal.ZoneTransfer{zt}, Activations: []causal.ActivationRecord{activation}}); err != nil {
		t.Fatal(err)
	}
	offer, err := source.FreezeRegion("op")
	if err != nil {
		t.Fatal(err)
	}
	if err = target.StageCausal(offer); err != nil {
		t.Fatal(err)
	}
	if err = emitAllZoneTransfers(source, "op"); err != nil {
		t.Fatal(err)
	}
	cert, err := source.EmitCausal("op")
	if err != nil {
		t.Fatal(err)
	}
	if err = target.InstallCausal(cert); err != nil {
		t.Fatal(err)
	}
	if err = source.CompleteCausal("op"); err != nil {
		t.Fatal(err)
	}
	if err = source.CollectTransferred("op"); err != nil {
		t.Fatal(err)
	}
	record.Metrics[0] = 3
	if _, err = target.Write("after-region", record); err != nil {
		t.Fatal(err)
	}

	// Delayed messages of the finished operation, carrying the old bytes.
	if err = target.StageZone("op", sh.VNode, snap); err != nil {
		t.Fatalf("late stage-zone: %v", err)
	}
	if err = target.InstallZone("op", zt); err != nil {
		t.Fatalf("late install-zone: %v", err)
	}
	check := func(when string) {
		t.Helper()
		got, err := target.Snapshot(zone)
		if err != nil || len(got.Records) != 1 || got.Records[0].Metrics[0] != 3 {
			t.Fatalf("%s: receiver lost its later write: %+v %v", when, got, err)
		}
		for name, store := range map[string]*Store{"source": source, "target": target} {
			state, err := store.CausalState()
			if err != nil {
				t.Fatal(err)
			}
			transfer, ok := state.Transfers["op"]
			if !ok || !transfer.Installed || transfer.Certificate.Digest() != cert.Digest() {
				t.Fatalf("%s %s: completed transfer record lost: %+v", when, name, transfer)
			}
			if zs := zoneStates(t, store, "op"); len(zs) != 0 || len(transfer.Snapshots) != 0 {
				t.Fatalf("%s %s: completed transfer still holds %d zone states", when, name, len(zs))
			}
		}
		record.Metrics[0] = 9
		if _, err := source.Write(when+"-stale", record); err == nil {
			t.Fatalf("%s: former holder acknowledged a write", when)
		}
	}
	check("live")
	if err := source.Close(); err != nil {
		t.Fatal(err)
	}
	if err := target.Close(); err != nil {
		t.Fatal(err)
	}
	source = openTestData(t, filepath.Join(dir, "d.db"), "D")
	target = openTestData(t, filepath.Join(dir, "j.db"), "J")
	defer source.Close()
	defer target.Close()
	check("reopened")
}
