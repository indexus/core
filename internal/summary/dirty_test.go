package summary

import (
	"testing"
	"time"

	"github.com/indexus/go-indexus-core/internal/tree"
)

// A write marks its boundary without waiting for Mu, however long a flush
// or a fold holds it; the next flush queues the edge as stale, once per
// boundary however many writes marked it.
func TestWriteMarkDoesNotWaitForTheTreeLock(t *testing.T) {
	tr := &Tree{}
	key := tree.Key{Collection: "aaaaaaaaaaaaaaaa", Location: "AB"}
	tr.Mu.Lock()
	done := make(chan struct{})
	go func() {
		for range 1000 {
			tr.markDirty(key)
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("a write mark waited for the tree lock")
	}
	if len(tr.pendingEdges) != 0 {
		t.Fatal("the mark queued an edge without the lock")
	}
	tr.drainDirtyLocked()
	edge := tr.Edges[key]
	_, queued := tr.pendingEdges[key]
	stale := edge != nil && edge.Stale
	// Nothing left for the timers this armed: the tree has no store.
	tr.pendingEdges, tr.Edges = nil, nil
	tr.Mu.Unlock()
	tr.dirtyMu.Lock()
	marksLeft := len(tr.dirty)
	tr.dirtyMu.Unlock()
	if !queued || !stale || marksLeft != 0 {
		t.Fatalf("after the drain: queued %v, stale %v, %d marks left", queued, stale, marksLeft)
	}
}
