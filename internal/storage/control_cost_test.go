package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
)

// Cost of the causal control document during a handoff, by region size
// (REM-121): its bytes, one CausalState, and one FreezeZones of a single zone,
// which runs under writeMu and rowsMu. Run with INDEXUS_CONTROL_COST=1.
func TestControlDocumentCostByRegionSize(t *testing.T) {
	if os.Getenv("INDEXUS_CONTROL_COST") != "1" {
		t.Skip("set INDEXUS_CONTROL_COST=1")
	}
	for _, zones := range []int{1000, 10000, 40000} {
		dir := t.TempDir()
		s, err := OpenWithOptions(filepath.Join(dir, "s.db"), "D", "test", 1<<34, Options{NoSync: true, BatchWrites: true})
		if err != nil {
			t.Fatal(err)
		}
		holder, err := s.CausalHolder("d")
		if err != nil {
			t.Fatal(err)
		}
		genesis := causal.Genesis{Cluster: "test", Holder: holder}
		if err := s.InitCausal(protocol.VNodeDescriptor{Name: "D", ID: protocol.ID{1}}, genesis); err != nil {
			t.Fatal(err)
		}
		var keys []protocol.ZoneKey
		for i := range zones {
			r := Record{Collection: "0000000000000001", Location: fmt.Sprintf("%08x", i*2654435761), ID: fmt.Sprint("item-", i), Metrics: []float64{1}}
			if _, err := s.Write(fmt.Sprint("request-", i), r); err != nil {
				t.Fatal(err)
			}
			if i < 4 {
				z, _ := protocol.NewZoneKey(r.Collection, r.Location)
				keys = append(keys, z)
			}
		}
		target := causal.Holder{VNode: "J", Host: "J", Storage: "disk-j"}
		started := time.Now()
		if _, err := s.CaptureCausal("op", genesis.Token(), target, causal.Region{}); err != nil {
			t.Fatal(err)
		}
		capture := time.Since(started)
		raw, _ := read(s, func(tx *Tx) ([]byte, error) { return append([]byte(nil), tx.value(meta(causalKey))...), nil })
		started = time.Now()
		state, err := s.CausalState()
		if err != nil {
			t.Fatal(err)
		}
		readState := time.Since(started)
		started = time.Now()
		if _, err := s.CausalState(); err != nil {
			t.Fatal(err)
		}
		readAgain := time.Since(started)
		started = time.Now()
		if _, err := s.FreezeZones("op", keys[:1]); err != nil {
			t.Fatal(err)
		}
		freeze := time.Since(started)
		t.Logf("zones=%6d control=%8d bytes transfer.zones=%6d capture=%v causalState=%v again=%v freezeOneZone=%v",
			zones, len(raw), len(state.Transfers["op"].Zones), capture.Round(time.Millisecond), readState.Round(time.Millisecond), readAgain.Round(time.Millisecond), freeze.Round(time.Millisecond))
		s.Close()
	}
}
