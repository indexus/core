package storage

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
)

// warmTransferOf captures a warm transfer "op" of n leaf zones.
func warmTransferOf(t *testing.T, n int) (*Store, []protocol.ZoneKey) {
	t.Helper()
	s, err := OpenWithOptions(filepath.Join(t.TempDir(), "s.db"), "D", "test", 1<<30, Options{NoSync: true, BatchWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	holder, _ := s.CausalHolder("d")
	genesis := causal.Genesis{Cluster: "test", Holder: holder}
	if err := s.InitCausal(protocol.VNodeDescriptor{Name: "D", ID: protocol.ID{1}}, genesis); err != nil {
		t.Fatal(err)
	}
	var keys []protocol.ZoneKey
	for i := range n {
		r := Record{Collection: "0000000000000001", Location: fmt.Sprintf("%08x", uint32(i*2654435761)), ID: fmt.Sprint("item-", i), Metrics: []float64{1}}
		if _, err := s.Write(fmt.Sprint("request-", i), r); err != nil {
			t.Fatal(err)
		}
		z, _ := protocol.NewZoneKey(r.Collection, r.Location)
		keys = append(keys, z)
	}
	if _, err := s.CaptureCausal("op", genesis.Token(), causal.Holder{VNode: "J", Host: "J", Storage: "disk-j"}, causal.Region{}); err != nil {
		t.Fatal(err)
	}
	return s, keys
}

func controlDoc(t *testing.T, s *Store) []byte {
	t.Helper()
	raw, err := read(s, func(tx *Tx) ([]byte, error) { return bytes.Clone(tx.value(meta(causalKey))), nil })
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// XFER-KEYS-1: a batch of a split writes its own zones, never the states of
// the whole operation. Each freeze and emit rewrote a control document holding
// one entry per zone of the operation: 60 000 for one local split, 83 % of its
// time (docs/benchmarks/elasticity.md, 2026-11-18 evening).
func TestFreezeAndEmitWriteTheirZonesOnly(t *testing.T) {
	small, _ := warmTransferOf(t, 20)
	large, keys := warmTransferOf(t, 2000)
	if a, b := len(controlDoc(t, small)), len(controlDoc(t, large)); b > a+256 {
		t.Fatalf("control document grows with the operation: %d bytes for 20 zones, %d for 2000", a, b)
	}
	if got := len(zoneStates(t, large, "op")); got != len(keys) {
		t.Fatalf("%d zone states, want %d", got, len(keys))
	}
	if _, err := large.FreezeZones("op", keys[:1]); err != nil {
		t.Fatal(err)
	}
	before := controlDoc(t, large)
	if _, err := large.FreezeZones("op", keys[1:65]); err != nil {
		t.Fatal(err)
	}
	if _, err := large.EmitZoneTransfers("op", keys[:65]); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, controlDoc(t, large)) {
		t.Fatal("a batch after the first freeze rewrote the control document")
	}
	states := zoneStates(t, large, "op")
	for _, z := range keys[:65] {
		if st := states[sealKey(z)]; !st.Frozen || !st.Transferred {
			t.Fatalf("zone %s: %+v after freeze and emit", z.Location, st)
		}
	}
	if st := states[sealKey(keys[65])]; st.Frozen || st.Transferred {
		t.Fatalf("zone outside the batch changed: %+v", st)
	}
	r := Record{Collection: keys[0].Collection, Location: keys[0].Location, ID: "late"}
	if _, _, _, err := large.ApplyRecord("late", r); err == nil {
		t.Fatal("a flipped zone stayed writable at the source")
	}
	r.Location = keys[100].Location
	if _, _, _, err := large.ApplyRecord("live", r); err != nil {
		t.Fatalf("an unfrozen sibling refused a write: %v", err)
	}
}

// A control document written before XFER-KEYS-1 keeps its zone states
// inline: they are read there, and its next write moves them to rows.
func TestLegacyZoneStatesAreReadThenMoved(t *testing.T) {
	s, keys := warmTransferOf(t, 4)
	legacy, _ := protocol.NewZoneKey("0000000000000001", "zzzzzzzz")
	if err := s.update(func(tx *Tx) error {
		var doc map[string]any
		if err := json.Unmarshal(tx.value(meta(causalKey)), &doc); err != nil {
			return err
		}
		transfer := doc["Transfers"].(map[string]any)["op"].(map[string]any)
		transfer["Zones"] = map[string]ZoneState{sealKey(legacy): {Zone: legacy, Frozen: true}}
		raw, err := json.Marshal(doc)
		if err != nil {
			return err
		}
		version := sha256.Sum256(raw)
		if err := tx.put(meta(causalKey), raw); err != nil {
			return err
		}
		return tx.put(meta(controlVersionKey), version[:])
	}); err != nil {
		t.Fatal(err)
	}
	if !zoneStates(t, s, "op")[sealKey(legacy)].Frozen {
		t.Fatal("legacy zone state not read")
	}
	r := Record{Collection: legacy.Collection, Location: legacy.Location, ID: "x"}
	if _, _, _, err := s.ApplyRecord("x", r); err == nil {
		t.Fatal("a zone frozen in a legacy document accepted a write")
	}
	if _, err := s.FreezeZones("op", keys[:1]); err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(controlDoc(t, s), []byte(`"Zones"`)) {
		t.Fatal("legacy zone states still in the control document after a write")
	}
	states := zoneStates(t, s, "op")
	if !states[sealKey(legacy)].Frozen || !states[sealKey(keys[0])].Frozen || len(states) != 5 {
		t.Fatalf("zone states after the move: %+v", states)
	}
}
