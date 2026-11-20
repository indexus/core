package summary

import (
	"testing"
	"time"

	"github.com/indexus/go-indexus-core/internal/mesh"
	"github.com/indexus/go-indexus-core/internal/tree"
)

// An edge waiting for its retry keeps a flush armed for it, even when an
// earlier flush replaced the timer its failure armed: one timer serves every
// edge, and nothing else would wake an edge once writes stop.
func TestAnEdgeWaitingForItsRetryKeepsAFlushArmed(t *testing.T) {
	tr := &Tree{}
	key := tree.Key{Collection: "aaaaaaaaaaaaaaaa", Location: "AB"}
	retry := time.Now().Add(time.Hour)
	tr.Edges = map[tree.Key]*Edge{key: {Pending: &mesh.Contribution{}, retryAt: retry}}
	tr.pendingEdges = map[tree.Key]struct{}{key: {}}
	tr.FlushPendingEdges() // the timer armed at its failure was replaced, then fired
	tr.Mu.Lock()
	defer tr.Mu.Unlock()
	armed := tr.flushTimer != nil && !tr.flushAt.After(retry)
	tr.StopFlushLocked()
	if !armed {
		t.Fatal("no flush armed for the edge's retry: it stays pending for good")
	}
}
