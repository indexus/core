package cluster

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
)

func TestCausalLateGCDoesNotDeleteReturnedAuthority(t *testing.T) {
	source := openTestData(t, filepath.Join(t.TempDir(), "d.db"), "D")
	target := openTestData(t, filepath.Join(t.TempDir(), "j.db"), "J")
	defer source.Close()
	defer target.Close()
	sh, _ := source.CausalHolder("d")
	th, _ := target.CausalHolder("j")
	root := protocol.VNodeDescriptor{Name: "D", ID: protocol.ID{1}}
	genesis := causal.Genesis{Cluster: "test", Holder: sh}
	for _, store := range []*DataStore{source, target} {
		if err := store.InitCausal(root, genesis); err != nil {
			t.Fatal(err)
		}
	}
	record := Record{Collection: "demo", Location: "aa", ID: "row", Metrics: []float64{1}}
	if _, err := source.Write(0, "original", record); err != nil {
		t.Fatal(err)
	}
	transfer := func(from, to *DataStore, operation string, token causal.Token, holder causal.Holder) causal.Certificate {
		t.Helper()
		offer, err := from.PrepareCausal(operation, token, holder, causal.Region{})
		if err != nil {
			t.Fatal(err)
		}
		if err = to.StageCausal(offer); err != nil {
			t.Fatal(err)
		}
		if err = emitAllZoneTransfers(from, operation); err != nil {
			t.Fatal(err)
		}
		cert, err := from.EmitCausal(operation)
		if err != nil {
			t.Fatal(err)
		}
		if err = to.InstallCausal(cert); err != nil {
			t.Fatal(err)
		}
		return cert
	}
	first := transfer(source, target, "out", genesis.Token(), th)
	// The install ACK is delayed. A later transfer returns the same region before
	// the first source GC is delivered, as concurrent reconciliation can do.
	_ = transfer(target, source, "back", causal.Token{Certificate: first.Digest()}, sh)
	record.Metrics[0] = 2
	if _, err := source.Write(0, "new-ack", record); err != nil {
		t.Fatal(err)
	}
	if err := source.CompleteCausal("out"); err != nil {
		t.Fatal(err)
	}
	zone, _ := recordZone(record)
	snap, err := source.Snapshot(zone)
	if err != nil || len(snap.Records) != 1 || snap.Records[0].Metrics[0] != 2 {
		t.Fatalf("late GC erased newly acknowledged state: %+v %v", snap, err)
	}
}

func TestCausalInventoryRefusesInstalledShadow(t *testing.T) {
	source := openTestData(t, filepath.Join(t.TempDir(), "d.db"), "D")
	target := openTestData(t, filepath.Join(t.TempDir(), "j.db"), "J")
	defer source.Close()
	defer target.Close()
	sh, _ := source.CausalHolder("d")
	th, _ := target.CausalHolder("j")
	root := protocol.VNodeDescriptor{Name: "D", ID: protocol.ID{1}}
	genesis := causal.Genesis{Cluster: "test", Holder: sh}
	for _, store := range []*DataStore{source, target} {
		if err := store.InitCausal(root, genesis); err != nil {
			t.Fatal(err)
		}
	}
	record := Record{Collection: "demo", Location: "aa", ID: "row"}
	if _, err := source.Write(0, "ack", record); err != nil {
		t.Fatal(err)
	}
	offer, err := source.PrepareCausal("out", genesis.Token(), th, causal.Region{})
	if err != nil {
		t.Fatal(err)
	}
	if err = target.StageCausal(offer); err != nil {
		t.Fatal(err)
	}
	if err = emitAllZoneTransfers(source, "out"); err != nil {
		t.Fatal(err)
	}
	cert, err := source.EmitCausal("out")
	if err != nil {
		t.Fatal(err)
	}
	if err = target.InstallCausal(cert); err != nil {
		t.Fatal(err)
	}
	if rows, err := target.CausalInventory(); !errors.Is(err, ErrNotReady) {
		t.Fatalf("unactivated holder returned apparent complete data: %+v %v", rows, err)
	}
}

func TestCausalEmptyPreloadReservesAgainstMove(t *testing.T) {
	source := openTestData(t, filepath.Join(t.TempDir(), "d.db"), "D")
	target := openTestData(t, filepath.Join(t.TempDir(), "j.db"), "J")
	defer source.Close()
	defer target.Close()
	sh, _ := source.CausalHolder("d")
	th, _ := target.CausalHolder("j")
	root := protocol.VNodeDescriptor{Name: "D", ID: protocol.ID{1}}
	g := causal.Genesis{Cluster: "test", Holder: sh}
	for _, s := range []*DataStore{source, target} {
		if err := s.InitCausal(root, g); err != nil {
			t.Fatal(err)
		}
	}
	offer, err := source.PrepareCausal("out", g.Token(), th, causal.Region{})
	if err != nil {
		t.Fatal(err)
	}
	if err = target.StageCausal(offer); err != nil {
		t.Fatal(err)
	}
	if err = emitAllZoneTransfers(source, "out"); err != nil {
		t.Fatal(err)
	}
	cert, err := source.EmitCausal("out")
	if err != nil {
		t.Fatal(err)
	}
	if err = target.InstallCausal(cert); err != nil {
		t.Fatal(err)
	}
	if err = source.CompleteCausal("out"); err != nil {
		t.Fatal(err)
	}
	back, err := target.CaptureCausal("back", causal.Token{Certificate: cert.Digest()}, sh, causal.Region{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = source.PreloadCausal(back); err != nil {
		t.Fatal(err)
	}
	moved := causal.Holder{VNode: "D", Host: "moved", Storage: "new-disk"}
	if err = source.BeginCausalMove(moved); !errors.Is(err, ErrNotReady) {
		t.Fatalf("MOVE bypassed accepted empty incoming scope: %v", err)
	}
}
