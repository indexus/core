package storage

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
)

func zonePair(t *testing.T) (protocol.ZoneKey, protocol.ZoneKey, protocol.ZoneKey) {
	t.Helper()
	parent, err := protocol.NewZoneKey("Demo000000000000", "a")
	if err != nil {
		t.Fatal(err)
	}
	left, err := protocol.NewZoneKey("Demo000000000000", "aa")
	if err != nil {
		t.Fatal(err)
	}
	right, err := protocol.NewZoneKey("Demo000000000000", "ab")
	if err != nil {
		t.Fatal(err)
	}
	return parent, left, right
}

func TestMIG1_EmitCausalRequiresTransferredZones(t *testing.T) {
	source := openTestData(t, filepath.Join(t.TempDir(), "d.db"), "D")
	target := openTestData(t, filepath.Join(t.TempDir(), "j.db"), "J")
	defer source.Close()
	defer target.Close()
	sh, _ := source.CausalHolder("d")
	th, _ := target.CausalHolder("j")
	root := protocol.VNodeDescriptor{Name: "D", ID: protocol.ID{1}}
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
	if _, err := source.PrepareCausal("op", genesis.Token(), th, causal.Region{}); err != nil {
		t.Fatal(err)
	}
	if _, err := source.EmitCausal("op"); !errors.Is(err, ErrNotReady) {
		t.Fatalf("EmitCausal before TRANSFERRED: %v", err)
	}
	if err := emitAllZoneTransfers(source, "op"); err != nil {
		t.Fatal(err)
	}
	if _, err := source.EmitCausal("op"); err != nil {
		t.Fatal(err)
	}
}

func TestMIG1_CollectTransferredAfterMigrationSet(t *testing.T) {
	source := openTestData(t, filepath.Join(t.TempDir(), "d.db"), "D")
	target := openTestData(t, filepath.Join(t.TempDir(), "j.db"), "J")
	defer source.Close()
	defer target.Close()
	sh, _ := source.CausalHolder("d")
	th, _ := target.CausalHolder("j")
	root := protocol.VNodeDescriptor{Name: "D", ID: protocol.ID{1}}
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
	offer, err := source.PrepareCausal("op", genesis.Token(), th, causal.Region{})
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
	zone, _ := recordZone(record)
	if _, err = source.Snapshot(zone); err != nil && !errors.Is(err, ErrNotReady) {
		t.Fatal(err)
	}
}

func TestZONE2_ParentFlipsAfterChildren(t *testing.T) {
	source := openTestData(t, filepath.Join(t.TempDir(), "d.db"), "D")
	defer source.Close()
	sh, _ := source.CausalHolder("d")
	th := causal.Holder{VNode: "J", Host: "j", Storage: "disk-j"}
	root := protocol.VNodeDescriptor{Name: "D", ID: protocol.ID{1}}
	genesis := causal.Genesis{Cluster: "test", Holder: sh}
	if err := source.InitCausal(root, genesis); err != nil {
		t.Fatal(err)
	}
	parent, left, right := zonePair(t)
	for i, z := range []protocol.ZoneKey{parent, left, right} {
		record := Record{Collection: z.Collection, Location: z.Location, ID: "row", Metrics: []float64{float64(i)}}
		if _, err := source.Write("put-"+z.Location, record); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := source.CaptureCausal("op", genesis.Token(), th, causal.Region{}); err != nil {
		t.Fatal(err)
	}
	if _, err := source.FreezeZone("op", parent); !errors.Is(err, ErrNotReady) {
		t.Fatalf("parent froze before children: %v", err)
	}
	if _, err := source.FreezeZone("op", left); err != nil {
		t.Fatal(err)
	}
	if _, err := source.EmitZoneTransfer("op", left); err != nil {
		t.Fatal(err)
	}
	if _, err := source.FreezeZone("op", parent); !errors.Is(err, ErrNotReady) {
		t.Fatalf("parent froze with a live child: %v", err)
	}
	if _, err := source.FreezeZone("op", right); err != nil {
		t.Fatal(err)
	}
	if _, err := source.EmitZoneTransfer("op", right); err != nil {
		t.Fatal(err)
	}
	if _, err := source.FreezeZone("op", parent); err != nil {
		t.Fatal(err)
	}
}

func TestCausalZoneCycleAndCrashCuts(t *testing.T) {
	sp, tp := filepath.Join(t.TempDir(), "s.db"), filepath.Join(t.TempDir(), "t.db")
	source, target := openTestData(t, sp, "D"), openTestData(t, tp, "J")
	defer func() { source.Close(); target.Close() }()
	sh, _ := source.CausalHolder("d")
	th, _ := target.CausalHolder("j")
	left := Record{Collection: "Demo000000000000", Location: "aa", ID: "left", Metrics: []float64{1}}
	right := Record{Collection: "Demo000000000000", Location: "ab", ID: "right", Metrics: []float64{2}}
	leftZone, err := recordZone(left)
	if err != nil {
		t.Fatal(err)
	}
	root := protocol.VNodeDescriptor{Name: "D", ID: leftZone.ID}
	root.ID[0] ^= 128
	added := protocol.VNodeDescriptor{Name: "J", ID: leftZone.ID}
	genesis := causal.Genesis{Cluster: "test", Holder: sh}
	for _, store := range []*Store{source, target} {
		if err := store.InitCausal(root, genesis); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := source.Write("left", left); err != nil {
		t.Fatal(err)
	}
	if _, err := source.Write("right", right); err != nil {
		t.Fatal(err)
	}
	if _, err := source.CaptureCausal("op", genesis.Token(), th, causal.Region{}); err != nil {
		t.Fatal(err)
	}
	created := Record{Collection: "Demo000000000000", Location: "ac", ID: "born", Metrics: []float64{3}}
	if _, err := source.Write("born", created); err != nil {
		t.Fatal(err)
	}
	transfer, ok, err := source.LoadCausalTransfer("op")
	if err != nil || !ok {
		t.Fatal(err, ok)
	}
	born, _ := protocol.NewZoneKey("Demo000000000000", "ac")
	if _, exists := transfer.Zones[sealKey(born)]; !exists {
		t.Fatal("zone created during migration was not added to the MigrationSet")
	}
	zone, _ := protocol.NewZoneKey("Demo000000000000", "aa")
	sibling, _ := protocol.NewZoneKey("Demo000000000000", "ab")
	if _, err := source.FreezeZone("op", zone); err != nil {
		t.Fatal(err)
	}
	if _, err := source.Write("frozen-left", left); !errors.Is(err, ErrFrozen) {
		t.Fatalf("frozen zone ACK: %v", err)
	}
	if _, err := source.Write("live-right", right); err != nil {
		t.Fatal(err)
	}
	snap, ok, err := source.LoadCausalTransfer("op")
	if err != nil || !ok {
		t.Fatal(err, ok)
	}
	var frozen Snapshot
	for _, item := range snap.Snapshots {
		if item.Zone.ID == zone.ID {
			frozen = item
		}
	}
	if frozen.Seq == 0 {
		if frozen, err = source.FreezeZone("op", zone); err != nil {
			t.Fatal(err)
		}
	}
	if err := target.StageZone("op", sh.VNode, frozen); err != nil {
		t.Fatal(err)
	}
	source.Close()
	source = openTestData(t, sp, "D")
	if _, err := source.Write("frozen-restart", left); !errors.Is(err, ErrFrozen) {
		t.Fatalf("restart lost the zone fence: %v", err)
	}
	zt, err := source.EmitZoneTransfer("op", zone)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := source.Write("after-transfer", left); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("donor ACK after ZoneTransfer: %v", err)
	}
	if err := target.InstallZone("op", zt); err != nil {
		t.Fatal(err)
	}
	activation := causal.ActivationRecord{VNode: added, Holder: th, Op: causal.Dot{Actor: th.Storage, Sequence: 1}, ZoneProof: []causal.ZoneRef{zone}}
	if err := target.MergeCausal(causal.TopologyDelta{ZoneTransfers: []causal.ZoneTransfer{zt}, Activations: []causal.ActivationRecord{activation}}); err != nil {
		t.Fatal(err)
	}
	if _, err := target.Write("left", left); err != nil {
		t.Fatal(err)
	}
	if _, err := source.Write("still-right", Record{Collection: sibling.Collection, Location: sibling.Location, ID: "right", Metrics: []float64{2}}); err != nil {
		t.Fatal(err)
	}
	if _, err := source.FreezeRegion("op"); err != nil {
		t.Fatal(err)
	}
	if err := emitAllZoneTransfers(source, "op"); err != nil {
		t.Fatal(err)
	}
	if _, err := source.EmitCausal("op"); err != nil {
		t.Fatal(err)
	}
}

func TestZONE1_RegionCertKeepsReceiverWrites(t *testing.T) {
	source := openTestData(t, filepath.Join(t.TempDir(), "d.db"), "D")
	target := openTestData(t, filepath.Join(t.TempDir(), "j.db"), "J")
	defer source.Close()
	defer target.Close()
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
	zone, err := recordZone(record)
	if err != nil {
		t.Fatal(err)
	}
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
	record.Metrics[0] = 2
	if _, err = target.Write("post-install", record); err != nil {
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
	got, err := target.Snapshot(zone)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Records) != 1 || got.Records[0].Metrics[0] != 2 {
		t.Fatalf("region certificate clobbered the receiver ACK: %+v", got)
	}
}

func TestMergeZoneFlagsPreservesZeroAddressIdentity(t *testing.T) {
	zone, err := protocol.NewZoneKey("0000000000000000", "0")
	if err != nil || !zone.ID.IsZero() {
		t.Fatalf("fixture: %v", err)
	}
	incoming := map[string]ZoneState{"zero": {Zone: zone, Frozen: true}}
	merged := mergeKeepZoneFlags(nil, incoming)
	if merged["zero"].Zone != zone || !merged["zero"].Frozen {
		t.Fatal("zero routing address erased a real zone")
	}
}

func TestCausalInventoryRefusesUnconfirmedOutgoingZoneInstallation(t *testing.T) {
	source := openTestData(t, filepath.Join(t.TempDir(), "d.db"), "D")
	defer source.Close()
	target := openTestData(t, filepath.Join(t.TempDir(), "j.db"), "J")
	defer target.Close()
	sh, _ := source.CausalHolder("d")
	th, _ := target.CausalHolder("j")
	root := protocol.VNodeDescriptor{Name: "D", ID: protocol.ID{1}}
	genesis := causal.Genesis{Cluster: "test", Holder: sh}
	if err := source.InitCausal(root, genesis); err != nil {
		t.Fatal(err)
	}
	row := Record{Collection: "Demo000000000000", Location: "aa", ID: "accepted"}
	if _, err := source.Write("put", row); err != nil {
		t.Fatal(err)
	}
	transfer, err := source.PrepareCausal("op", genesis.Token(), th, causal.Region{})
	if err != nil {
		t.Fatal(err)
	}
	for _, snap := range transfer.Snapshots {
		if _, err := source.FreezeZone("op", snap.Zone); err != nil {
			t.Fatal(err)
		}
		if _, err := source.EmitZoneTransfer("op", snap.Zone); err != nil {
			t.Fatal(err)
		}
	}
	// Emission fences the donor, but the target has not installed any bytes.
	// An empty "complete" inventory would turn an allowed zero-writer gap
	// into false evidence of missing acknowledged data.
	if _, err := source.CausalInventory(); !errors.Is(err, ErrFrozen) {
		t.Fatalf("unconfirmed outgoing data reported complete: %v", err)
	}
}
