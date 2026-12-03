package storage

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/tree"
)

// REM-162: a write keeps its record in the history only while a transfer of
// its zone, sent from this disk, is open (or replicas are on). Before the
// transfer, after a restart in the middle of it, and after it ends.
func TestHistoryKeepsRecordsOnlyWhileATransferIsOpen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "slim.db")
	store, err := OpenWithOptions(path, "D", "test", 1<<26, Options{NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	holder, err := store.Endpoint("D")
	if err != nil {
		t.Fatal(err)
	}
	g := causal.Genesis{Cluster: "test", Holder: holder}
	if err := store.InitCausal(tree.VNodeDescriptor{Name: "D", ID: tree.ID{1}}, g); err != nil {
		t.Fatal(err)
	}
	write := func(s *Store, id string) uint64 {
		t.Helper()
		m, _, err := s.Apply("req-"+id, Record{Collection: "0AABCDEFGH123456", Location: "W000000000000000", ID: id, Metrics: []float64{1}})
		if err != nil {
			t.Fatal(err)
		}
		return m.Seq
	}
	zone, err := recordZone(Record{Collection: "0AABCDEFGH123456", Location: "W000000000000000", ID: "any"})
	if err != nil {
		t.Fatal(err)
	}
	replayable := func(s *Store, seq uint64) bool {
		t.Helper()
		got, err := s.Mutations(zone, seq-1, seq)
		if errors.Is(err, ErrSequence) {
			return false
		}
		if err != nil || len(got) != 1 || got[0].Record.Collection == "" {
			t.Fatalf("seq %d: %+v %v", seq, got, err)
		}
		return true
	}

	before := write(store, "before")
	if replayable(store, before) {
		t.Fatal("a write with no transfer open kept its record")
	}
	op, err := store.BeginCausal(context.Background(), g.Right().ID, causal.Endpoint{Owner: causal.Owner{VNode: "J", Storage: "disk-j"}, Host: "J"}, tree.Region{})
	if err != nil {
		t.Fatal(err)
	}
	during := write(store, "during")
	if !replayable(store, during) {
		t.Fatal("a write during an open transfer is not replayable")
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = OpenWithOptions(path, "D", "test", 1<<26, Options{NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	reopened := write(store, "reopened")
	if !replayable(store, reopened) {
		t.Fatal("a restart forgot the open transfer")
	}
	if err := store.AbortCausal(op.Cession.ID); err != nil {
		t.Fatal(err)
	}
	after := write(store, "after")
	if replayable(store, after) {
		t.Fatal("a write after the transfer ended kept its record")
	}
	// The fallback merge reads each record's seq from the slim entries too.
	err = store.view(func(tx *Tx) error {
		seqs := historyRecordSeqs(tx, zone)
		if seqs["before"] != before || seqs["during"] != during || seqs["after"] != after {
			t.Fatalf("record seqs %v", seqs)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	store.KeepReplayableHistory()
	if !replayable(store, write(store, "replicated")) {
		t.Fatal("KeepReplayableHistory did not keep the record")
	}
}
