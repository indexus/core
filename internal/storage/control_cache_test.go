package storage

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
)

// The decoded control cache (REM-121) hands out copies: editing what
// CausalState returned changes neither the cache nor the next read, and a
// commit that rewrites the document is seen at once.
func TestControlCacheReturnsIndependentCopies(t *testing.T) {
	s, holder := newPlanningStore(t, filepath.Join(t.TempDir(), "control.db"), "D")
	defer s.Close()
	genesis := causal.Genesis{Cluster: "planning", Holder: holder}
	if err := s.InitCausal(protocol.VNodeDescriptor{Name: "D", ID: protocol.ID{1}}, genesis); err != nil {
		t.Fatal(err)
	}
	var zones []protocol.ZoneKey
	for i := range 5 {
		r := Record{Collection: "0000000000000001", Location: fmt.Sprintf("%02x", i*37), ID: fmt.Sprint("item-", i), Metrics: []float64{1}}
		if _, _, applied, err := s.ApplyRecord(fmt.Sprint("request-", i), r); err != nil || !applied {
			t.Fatalf("apply %d: applied=%v err=%v", i, applied, err)
		}
		z, _ := protocol.NewZoneKey(r.Collection, r.Location)
		zones = append(zones, z)
	}
	if _, err := s.CaptureCausal("op", genesis.Token(), causal.Holder{VNode: "J", Host: "J", Storage: "disk-j"}, causal.Region{}); err != nil {
		t.Fatal(err)
	}
	encode := func(st CausalState) string { b, _ := json.Marshal(st); return string(b) }
	// Two reads: the second is served by the cache, and is the one edited.
	if _, err := s.CausalState(); err != nil {
		t.Fatal(err)
	}
	first, err := s.CausalState()
	if err != nil {
		t.Fatal(err)
	}
	want := encode(first)
	if len(first.Transfers["op"].Zones) != 5 {
		t.Fatalf("transfer lists %d zones, want 5", len(first.Transfers["op"].Zones))
	}
	// Edit everything a caller could edit.
	tr := first.Transfers["op"]
	for k := range tr.Zones {
		delete(tr.Zones, k)
	}
	tr.Certificate.Outputs[0].Holder.Host = "elsewhere"
	first.Transfers["op"] = tr
	first.Transfers["other"] = CausalTransfer{}
	first.Installed = append(first.Installed, causal.Token{Index: 9})
	first.Moving = &causal.Holder{VNode: "X", Host: "X", Storage: "x"}
	for range 2 {
		again, err := s.CausalState()
		if err != nil {
			t.Fatal(err)
		}
		if got := encode(again); got != want {
			t.Fatalf("an edit of a returned state leaked into a later read:\n got %.300s\nwant %.300s", got, want)
		}
	}
	// A commit that rewrites the document is read back, not the cached one.
	if _, err := s.FreezeZones("op", zones[:1]); err != nil {
		t.Fatal(err)
	}
	after, err := s.CausalState()
	if err != nil {
		t.Fatal(err)
	}
	frozen := 0
	for _, st := range after.Transfers["op"].Zones {
		if st.Frozen {
			frozen++
		}
	}
	if frozen != 1 {
		t.Fatalf("after freezing one zone, %d zones read as frozen", frozen)
	}
}
