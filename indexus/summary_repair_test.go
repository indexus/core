package indexus

import (
	"github.com/indexus/go-indexus-core/internal/storage"
	"testing"
	"time"
)

func TestSummaryInventoryFoldRetriesWhenANewerDeltaRejectsTheSnapshot(t *testing.T) {
	t.Setenv("INDEXUS_STORAGE_ENGINE", storage.EngineBbolt) // it edits the radix; zonelog folds nothing
	root := VNodeDescriptor{ID: ID{255}}
	root.Name = BASE64.Encode(root.ID.Bytes())
	f := newReadPhaseFixture(t, []VNodeDescriptor{root}, false, false)
	node, store := f.nodes[0], f.stores[0]
	first := storage.Record{Collection: "Demo000000000000", Location: "0", ID: "first", Metrics: []float64{1}}
	if _, err := store.Write("first", first); err != nil {
		t.Fatal(err)
	}
	if _, err := node.meshFoldOnAuthorityChange(true); err != nil {
		t.Fatal(err)
	}
	// Present the ordering the fold sees when its captured snapshot is at S
	// while a committed delta S+1 has already reached the derived cache.
	node.mesh.summaryMu.Lock()
	node.mesh.summaries.lookup("Demo000000000000", "0").applyDelta(2, NewAbelian(1, []float64{2}), nil)
	node.mesh.summaryMu.Unlock()
	if ran, err := node.meshFoldOnAuthorityChange(true); err != nil || !ran {
		t.Fatalf("stale fold: %t %v", ran, err)
	}
	if got := node.summaryOwned("Demo000000000000", "@"); got.Count() != 1 || got.Metric(0) != 1 {
		t.Fatal("rebuild did not restore canonical data", got)
	}
	second := first
	second.ID = "second"
	second.Metrics = []float64{2}
	if _, err := store.Write("second", second); err != nil {
		t.Fatal(err)
	}
	if ran, err := node.meshFoldOnAuthorityChange(true); err != nil || !ran {
		t.Fatalf("pending repair did not retry: %t %v", ran, err)
	}
	if got := node.summaryOwned("Demo000000000000", "@"); got.Count() != 2 || got.Metric(0) != 3 {
		t.Fatalf("retry did not catch up: %v", got)
	}
	if ran, err := node.meshFoldOnAuthorityChange(false); err != nil || ran {
		t.Fatalf("completed repair rescanned unnecessarily: %t %v", ran, err)
	}
}

func TestOlderInventoryCompletionCannotClearANewerRetry(t *testing.T) {
	m := &meshRuntime{foldAttempt: 2, lastFold: time.Now()}
	m.finishInventoryFold(2, [32]byte{}, 2, false)
	m.finishInventoryFold(1, [32]byte{1}, 1, true)
	if !m.lastFold.IsZero() {
		t.Fatal("older fold cleared a newer incomplete repair")
	}
	m.foldAttempt = 3
	m.finishInventoryFold(3, [32]byte{2}, 3, true)
	if m.lastFold.IsZero() || m.lastFoldDigest != [32]byte{2} {
		t.Fatal("latest completed repair was not published")
	}
}

func TestUnchangedInventoryDoesNotRebuildOnExpiredTimer(t *testing.T) {
	n := newNodeOn(t, 5000)
	if _, err := n.meshFoldOnAuthorityChange(true); err != nil {
		t.Fatal(err)
	}
	n.mesh.lastFold = time.Now().Add(-2 * summaryInventoryEvery)
	if ran, err := n.meshFoldOnAuthorityChange(false); err != nil || ran {
		t.Fatalf("unchanged rescan: %t %v", ran, err)
	}
	if _, _, _, err := n.durableStore().ApplyRecord("revision-write", storage.Record{Collection: "Demo000000000000", Location: "abc", ID: "new", Metrics: []float64{7}}); err != nil {
		t.Fatal(err)
	}
	if ran, err := n.meshFoldOnAuthorityChange(false); err != nil || !ran {
		t.Fatalf("changed inventory skipped: %t %v", ran, err)
	}
	if got := n.summaryOwned("Demo000000000000", "@"); got.Count() != 1 || got.Metric(0) != 7 {
		t.Fatal(got)
	}
}
