package storage

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/indexus/go-indexus-core/internal/causal"
)

// A bundle already merged is acknowledged without waiting for an update in
// flight: piggybacked knowledge must not queue behind a write's fsync.
func TestMergeOfKnownKnowledgeDoesNotWaitForAnUpdate(t *testing.T) {
	store := openTestData(t, filepath.Join(t.TempDir(), "d.db"), "D")
	initTestCausal(t, store)
	state, err := store.CausalState()
	if err != nil {
		t.Fatal(err)
	}
	delta := causal.TopologyDelta{Certificates: []causal.Certificate{splitGenesis(state.Genesis, causal.Holder{VNode: "J", Host: "j", Storage: "disk-j"})}}
	if err := store.MergeCausal(delta); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CausalRouting(); err != nil { // cache the last commit
		t.Fatal(err)
	}
	store.writeMu.Lock() // an update holding writeMu through its fsync
	done := make(chan error, 2)
	go func() { done <- store.MergeCausal(delta) }()
	go func() { _, _, err := store.CausalIdentity(); done <- err }()
	for range 2 {
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(5 * time.Second):
			store.writeMu.Unlock()
			t.Fatal("a known bundle waited for the update in flight")
		}
	}
	store.writeMu.Unlock()
}
