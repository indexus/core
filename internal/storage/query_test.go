package storage

import (
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"testing"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
	bolt "go.etcd.io/bbolt"
)

func TestCausalPrefixInventoryKeepsCoincidentPathsAndCollectionsSeparate(t *testing.T) {
	s, _ := routingStore(t)
	const collection = "0000000000000001"
	for i, key := range []protocol.Key{
		{Collection: collection, Location: "0"},
		{Collection: collection, Location: "00"},
		{Collection: collection, Location: "000"},
		{Collection: collection, Location: "01"},
		{Collection: "0000000000000000", Location: "00"},
	} {
		if _, _, applied, err := s.ApplyRecord(fmt.Sprintf("seed-%d", i), Record{Collection: key.Collection, Location: key.Location, ID: "same-id", Metrics: []float64{float64(i)}}); err != nil || !applied {
			t.Fatalf("seed: applied=%t err=%v", applied, err)
		}
	}
	parent, _ := protocol.NewZoneKey(collection, "0")
	child, _ := protocol.NewZoneKey(collection, "00")
	if parent.ID != child.ID {
		t.Fatal("fixture does not contain coincident zone IDs")
	}
	for prefix, want := range map[string][]string{
		"@":   {"0", "00", "000", "01"},
		"0":   {"0", "00", "000", "01"},
		"00":  {"00", "000"},
		"000": {"000"},
		"z":   {},
	} {
		t.Run(prefix, func(t *testing.T) {
			inventory, err := s.CausalInventoryPrefix(collection, prefix)
			if err != nil {
				t.Fatal(err)
			}
			var locations []string
			for _, snapshot := range inventory {
				if snapshot.Zone.Collection != collection || len(snapshot.Records) != 1 || snapshot.Records[0].ID != "same-id" {
					t.Fatalf("zone identities were mixed: %+v", snapshot)
				}
				locations = append(locations, snapshot.Zone.Location)
			}
			sort.Strings(locations)
			if fmt.Sprint(locations) != fmt.Sprint(want) {
				t.Fatalf("got %v, want %v", locations, want)
			}
		})
	}
}

func TestCausalPrefixInventoryFiltersBeforeDecodingRecords(t *testing.T) {
	t.Setenv("INDEXUS_STORAGE_ENGINE", EngineBbolt) // it corrupts a record in the bbolt file
	s, _ := routingStore(t)
	const collection = "0000000000000001"
	for _, location := range []string{"a", "z"} {
		if _, _, _, err := s.ApplyRecord("seed:"+location, Record{Collection: collection, Location: location, ID: "row"}); err != nil {
			t.Fatal(err)
		}
	}
	other, _ := protocol.NewZoneKey(collection, "z")
	if err := s.db.Update(func(tx *bolt.Tx) error {
		return zoneRecords(tx.Bucket(liveBucket).Bucket(zoneBytes(other))).Put([]byte("row"), []byte("invalid unrelated JSON"))
	}); err != nil {
		t.Fatal(err)
	}
	rows, err := s.CausalInventoryPrefix(collection, "a")
	if err != nil || len(rows) != 1 || len(rows[0].Records) != 1 {
		t.Fatalf("unrelated records were decoded: %v %v", rows, err)
	}
	if _, err := s.CausalInventory(); err == nil {
		t.Fatal("fixture must fail when the complete inventory decodes the corrupt record")
	}
}

func TestCausalPrefixInventoryNeverCallsAnUninstalledEmptyShardComplete(t *testing.T) {
	source, genesis := routingStore(t)
	target, err := Open(filepath.Join(t.TempDir(), "target.db"), "J", "test", 1<<26)
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close()
	holder, _ := target.CausalHolder("target")
	state, _ := source.CausalState()
	if err := target.InitCausalReceiver(state.Root, genesis); err != nil {
		t.Fatal(err)
	}
	offer, err := source.PrepareCausal("empty-shard", genesis.Token(), holder, causal.Region{})
	if err != nil {
		t.Fatal(err)
	}
	if err := target.StageCausal(offer); err != nil {
		t.Fatal(err)
	}
	certificate, err := source.EmitCausal("empty-shard")
	if err != nil {
		t.Fatal(err)
	}
	if err := target.MergeCausal(causal.TopologyDelta{Certificates: []causal.Certificate{certificate}}); err != nil {
		t.Fatal(err)
	}
	if _, err := target.CausalInventoryPrefix("0000000000000001", "z"); !errors.Is(err, ErrNotReady) {
		t.Fatalf("uninstalled empty shard returned a complete result: %v", err)
	}
}

func TestCausalPrefixInventoryKeepsFreezeGuardOutsideRequestedPrefix(t *testing.T) {
	s, genesis := routingStore(t)
	row := Record{Collection: "0000000000000001", Location: "a", ID: "row"}
	if _, _, _, err := s.ApplyRecord("seed", row); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CaptureCausal("freeze", genesis.Token(), causal.Holder{VNode: "J", Host: "J", Storage: "disk-j"}, causal.Region{}); err != nil {
		t.Fatal(err)
	}
	z, _ := recordZone(row)
	if _, err := s.FreezeZone("freeze", z); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CausalInventoryPrefix(row.Collection, "z"); !errors.Is(err, ErrFrozen) {
		t.Fatalf("a filtered empty result hid an incomplete transfer: %v", err)
	}
}
