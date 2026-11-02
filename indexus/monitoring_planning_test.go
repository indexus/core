package indexus

import (
	"fmt"
	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/cluster"
	"testing"
)

func TestMonitoringPlanningParityIncludingFrozenSource(t *testing.T) {
	n := ownedNode(t)
	for i, location := range []string{"aa", "aa0", "bb"} {
		for j := range 3 {
			record := cluster.Record{Collection: "demo", Location: location, ID: fmt.Sprintf("row-%d", j), Deleted: j == 2, Metrics: []float64{float64(i + j)}}
			if _, _, _, err := n.durableStore().ApplyRecord(0, fmt.Sprintf("monitor-%d-%d", i, j), record); err != nil {
				t.Fatal(err)
			}
		}
	}
	check := func() {
		t.Helper()
		inventory, err := n.durableStore().Inventory(false)
		if err != nil {
			t.Fatal(err)
		}
		want, collections := 0, map[string]bool{}
		for _, snap := range inventory {
			collections[snap.Zone.Collection] = true
			for _, r := range snap.Records {
				if !r.Deleted {
					want++
				}
			}
		}
		count, err := n.Count()
		if err != nil || count != want || n.Items() != want {
			t.Fatalf("count=%d cached=%d want=%d err=%v", count, n.Items(), want, err)
		}
		c, z := n.OwnershipStats()
		if c != len(collections) || z != len(inventory) {
			t.Fatalf("ownership=%d/%d want=%d/%d", c, z, len(collections), len(inventory))
		}
		ownership, err := n.Ownership()
		if err != nil {
			t.Fatal(err)
		}
		zones := 0
		for _, locations := range ownership {
			zones += len(locations)
		}
		if len(ownership) != c || zones != z {
			t.Fatal("ownership surfaces disagree")
		}
	}
	check()
	state, err := n.durableStore().CausalState()
	if err != nil {
		t.Fatal(err)
	}
	// Frozen source retains physical rows but must report no writable ownership,
	// exactly like Inventory and PlanningStats rather than raw live-bucket counts.
	_, err = n.durableStore().PrepareCausal("monitor-freeze", state.Genesis.Token(), causal.Holder{VNode: "receiver", Storage: "receiver-disk", Host: "receiver-host"}, causal.Region{})
	if err != nil {
		t.Fatal(err)
	}
	check()
	if count, err := n.Count(); err != nil || count != 0 {
		t.Fatalf("frozen source=%d %v", count, err)
	}
}
