package storage

import (
	"fmt"
	"path/filepath"
	"testing"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
)

// REM-87: a permission check compares the 32-byte control version, and never
// reads the control document, which holds every zone of a transfer in flight.
func TestWritesDoNotReadTheControlDocument(t *testing.T) {
	s, holder := newPlanningStore(t, filepath.Join(t.TempDir(), "version.db"), "D")
	defer s.Close()
	genesis := causal.Genesis{Cluster: "planning", Holder: holder}
	if err := s.InitCausal(protocol.VNodeDescriptor{Name: "D", ID: protocol.ID{1}}, genesis); err != nil {
		t.Fatal(err)
	}
	apply := func(i int) {
		r := Record{Collection: "0000000000000001", Location: fmt.Sprintf("%02x", i%200), ID: fmt.Sprint("item-", i), Metrics: []float64{1}}
		if _, _, applied, err := s.ApplyRecord(fmt.Sprint("request-", i), r); err != nil || !applied {
			t.Fatalf("apply %d: applied=%v err=%v", i, applied, err)
		}
	}
	apply(0) // the first check after a control change decodes it once
	before := controlValueReads.Load()
	for i := 1; i <= 50; i++ {
		apply(i)
	}
	if n := controlValueReads.Load() - before; n != 0 {
		t.Fatalf("50 writes read the control document %d times, want 0", n)
	}
}

// A version left stale by a build without the key (which rewrote the
// document, then the node restarted) is not trusted: the document is read.
func TestStaleControlVersionIsNotTrusted(t *testing.T) {
	s, holder := newPlanningStore(t, filepath.Join(t.TempDir(), "stale.db"), "D")
	defer s.Close()
	genesis := causal.Genesis{Cluster: "planning", Holder: holder}
	if err := s.InitCausal(protocol.VNodeDescriptor{Name: "D", ID: protocol.ID{1}}, genesis); err != nil {
		t.Fatal(err)
	}
	state, err := s.CausalState()
	if err != nil {
		t.Fatal(err)
	}
	// Rewrite the document as an old build would: the version key is stale.
	moving := causal.Holder{VNode: "D", Host: "elsewhere", Storage: "disk-x"}
	edited := state
	edited.Moving = &moving
	edited.Knowledge, edited.Delta = state.Knowledge, causal.TopologyDelta{}
	if err := s.update(func(tx *Tx) error { return tx.putJSON(meta(causalKey), edited) }); err != nil {
		t.Fatal(err)
	}
	// The old build ran in another process: nothing it wrote is cached here.
	for i := range controlCache {
		controlCache[i].Store(nil)
	}
	s.causalCache.Store(nil)
	s.causalPrevious.Store(nil)
	for range 2 {
		got, err := s.CausalState()
		if err != nil {
			t.Fatal(err)
		}
		if got.Moving == nil || *got.Moving != moving {
			t.Fatalf("stale version served the old document: moving=%v", got.Moving)
		}
	}
}
