package indexus

import (
	"github.com/indexus/go-indexus-core/internal/storage"
	"testing"
	"time"
)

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
