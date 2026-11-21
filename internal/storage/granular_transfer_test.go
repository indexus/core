package storage

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
)

func TestGranularRegionFenceSurvivesReopenBeforeConsolidation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "source")
	source := openTestData(t, path, "D")
	defer func() { source.Close() }()
	holder, _ := source.CausalHolder("source")
	genesis := causal.Genesis{Cluster: "test", Holder: holder}
	receiver := openTestData(t, filepath.Join(t.TempDir(), "target"), "J")
	defer receiver.Close()
	for _, store := range []*Store{source, receiver} {
		if err := store.InitCausal(protocol.VNodeDescriptor{Name: "D", ID: protocol.ID{1}}, genesis); err != nil {
			t.Fatal(err)
		}
	}
	r := Record{Collection: "Demo000000000000", Location: "aa", ID: "seed", Metrics: []float64{1}}
	if _, err := source.Write("seed", r); err != nil {
		t.Fatal(err)
	}
	target, _ := receiver.CausalHolder("target")
	offer, err := source.BeginCausal(context.Background(), "op", genesis.Token(), target, causal.Region{})
	if err != nil || !offer.Granular || len(offer.Snapshots) != 0 {
		t.Fatalf("begin materialised regional payload: %v", err)
	}
	if _, err := source.FreezeRegion("op"); !errors.Is(err, ErrNotReady) {
		t.Fatalf("region fenced with an uncopied zone: %v", err)
	}
	if _, err := source.EmitCausal("op"); !errors.Is(err, ErrNotReady) {
		t.Fatalf("untransferred region emitted: %v", err)
	}
	if _, err := source.Write("still-writable", r); err != nil {
		t.Fatalf("failed closure froze pending data: %v", err)
	}
	zone, _ := protocol.NewZoneKey(r.Collection, r.Location)
	keys := []protocol.ZoneKey{zone}
	snaps, err := source.FreezeZones("op", keys)
	if err != nil {
		t.Fatal(err)
	}
	offer.Snapshots = snaps
	if _, err := receiver.PreloadCausal(offer); err != nil {
		t.Fatal(err)
	}
	if err := receiver.StageZones("op", "D", snaps); err != nil {
		t.Fatal(err)
	}
	proofs, err := source.EmitZoneTransfers("op", keys)
	if err != nil {
		t.Fatal(err)
	}
	if err := receiver.InstallZones("op", proofs); err != nil {
		t.Fatal(err)
	}
	if _, err := source.FreezeRegion("op"); !errors.Is(err, ErrNotReady) {
		t.Fatalf("region fenced before install ACK: %v", err)
	}
	if err := source.AckZoneInstalls("op", keys); err != nil {
		t.Fatal(err)
	}
	if _, err := source.FreezeRegion("op"); err != nil {
		t.Fatal(err)
	}
	if err := source.Close(); err != nil {
		t.Fatal(err)
	}
	source, err = OpenWithOptions(path, "D", "test", 1<<26, Options{NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	r.Location = "ab" // No per-zone fence: only the regional fence can refuse it.
	if _, err := source.Write("must-refuse-after-restart", r); !errors.Is(err, ErrFrozen) {
		t.Fatalf("restart reopened authority: %v", err)
	}
	state, err := source.CausalState()
	if err != nil || !state.Transfers["op"].Frozen || !state.Transfers["op"].Granular {
		t.Fatalf("fence not durable: %v", err)
	}
	snaps, err = source.FreezeZones("op", keys)
	if err != nil || len(snaps) != 1 || len(snaps[0].Records) != 1 {
		t.Fatalf("cannot resume frozen lot: %v", err)
	}
}
