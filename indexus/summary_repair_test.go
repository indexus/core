package indexus

import (
	"github.com/indexus/go-indexus-core/internal/cluster"
	"testing"
	"time"
)

func TestSummaryInventoryFoldRetriesWhenANewerDeltaRejectsTheSnapshot(t *testing.T) {
	root := VNodeDescriptor{ID: ID{255}}
	root.Name = BASE64.Encode(root.ID.Bytes())
	f := newReadPhaseFixture(t, []VNodeDescriptor{root}, false, false)
	node, store := f.nodes[0], f.stores[0]
	first := cluster.Record{Collection: "demo", Location: "0", ID: "first", Metrics: []float64{1}}
	if _, err := store.Write(0, "first", first); err != nil {
		t.Fatal(err)
	}
	if _, err := node.meshFoldOnAuthorityChange(true); err != nil {
		t.Fatal(err)
	}
	// Present the ordering the fold sees when its captured snapshot is at S
	// while a committed delta S+1 has already reached the derived cache.
	node.mesh.summaryMu.Lock()
	node.mesh.zones[Key{Collection: "demo", Location: "0"}].applyDelta(2, NewAbelian(1, []float64{2}), nil)
	node.mesh.summaryMu.Unlock()
	if ran, err := node.meshFoldOnAuthorityChange(true); err != nil || !ran {
		t.Fatalf("stale fold: %t %v", ran, err)
	}
	node.mesh.summaryMu.Lock()
	pending := node.mesh.lastFold.IsZero()
	node.mesh.summaryMu.Unlock()
	if !pending {
		t.Fatal("a rejected snapshot was acknowledged as a completed repair")
	}
	second := first
	second.ID = "second"
	second.Metrics = []float64{2}
	if _, err := store.Write(0, "second", second); err != nil {
		t.Fatal(err)
	}
	if ran, err := node.meshFoldOnAuthorityChange(false); err != nil || !ran {
		t.Fatalf("pending repair did not retry: %t %v", ran, err)
	}
	if got := node.summaryOwned("demo", "@"); got.Count() != 2 || got.Metric(0) != 3 {
		t.Fatalf("retry did not catch up: %v", got)
	}
	if ran, err := node.meshFoldOnAuthorityChange(false); err != nil || ran {
		t.Fatalf("completed repair rescanned unnecessarily: %t %v", ran, err)
	}
}

func TestOlderInventoryCompletionCannotClearANewerRetry(t *testing.T) {
	m := &meshRuntime{foldAttempt: 2, lastFold: time.Now()}
	m.finishInventoryFold(2, [32]byte{}, false)
	m.finishInventoryFold(1, [32]byte{1}, true)
	if !m.lastFold.IsZero() {
		t.Fatal("older fold cleared a newer incomplete repair")
	}
	m.foldAttempt = 3
	m.finishInventoryFold(3, [32]byte{2}, true)
	if m.lastFold.IsZero() || m.lastFoldDigest != [32]byte{2} {
		t.Fatal("latest completed repair was not published")
	}
}
