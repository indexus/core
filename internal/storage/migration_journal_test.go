package storage

import (
	"bytes"
	"errors"
	"path/filepath"
	"testing"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
	bolt "go.etcd.io/bbolt"
)

func TestWarmZoneJournalSurvivesRestartWithoutRewritingAuthority(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal.db")
	store, err := OpenWithOptions(path, "D", "test", 1<<26, Options{NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { store.Close() }()
	holder, _ := store.CausalHolder("D")
	genesis := causal.Genesis{Cluster: "test", Holder: holder}
	if err := store.InitCausal(protocol.VNodeDescriptor{Name: "D", ID: protocol.ID{1}}, genesis); err != nil {
		t.Fatal(err)
	}
	target := causal.Holder{VNode: "J", Host: "J", Storage: "disk-j"}
	if _, err := store.CaptureCausal("warm", genesis.Token(), target, causal.Region{}); err != nil {
		t.Fatal(err)
	}
	var original []byte
	if err := store.db.View(func(tx *bolt.Tx) error { original = bytes.Clone(tx.Bucket(metaBucket).Get(causalKey)); return nil }); err != nil {
		t.Fatal(err)
	}
	for _, location := range []string{"0", "00"} {
		if _, _, _, err := store.ApplyRecord(0, "new:"+location, Record{Collection: "0000000000000001", Location: location, ID: "same"}); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.db.View(func(tx *bolt.Tx) error {
		if !bytes.Equal(original, tx.Bucket(metaBucket).Get(causalKey)) {
			t.Fatal("zone birth rewrote authority control")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = OpenWithOptions(path, "D", "test", 1<<26, Options{NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	parent, _ := protocol.NewZoneKey("0000000000000001", "0")
	child, _ := protocol.NewZoneKey("0000000000000001", "00")
	if parent.ID != child.ID {
		t.Fatal("fixture does not exercise aliased parent/child geometry")
	}
	state, err := store.CausalState()
	if err != nil {
		t.Fatal(err)
	}
	if len(state.Transfers["warm"].Zones) != 2 {
		t.Fatal("restart lost warm zone discovery")
	}
	if _, err := store.FreezeZones("warm", []protocol.ZoneKey{parent}); !errors.Is(err, ErrNotReady) {
		t.Fatalf("parent bypassed untransferred journal child: %v", err)
	}
	if _, err := store.FreezeZones("warm", []protocol.ZoneKey{child}); err != nil {
		t.Fatal(err)
	}
	state, err = store.CausalState()
	if err != nil || !state.Transfers["warm"].Zones[sealKey(child)].Frozen {
		t.Fatal("journal overwrote child freeze")
	}
	if _, _, _, err := store.ApplyRecord(0, "forbidden", Record{Collection: "0000000000000001", Location: "00", ID: "same"}); !errors.Is(err, ErrFrozen) {
		t.Fatalf("journal reopened frozen writer: %v", err)
	}
}
