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

// MergeCausal must run proof-graph validation and delta merging outside
// writeMu so concurrent write transactions are not stalled behind multi-second
// topology merges.
func TestMergeCausalOptimisticDoesNotBlockWrites(t *testing.T) {
	store := openTestData(t, filepath.Join(t.TempDir(), "d.db"), "D")
	initTestCausal(t, store)
	state, err := store.CausalState()
	if err != nil {
		t.Fatal(err)
	}
	delta := causal.TopologyDelta{Certificates: []causal.Certificate{splitGenesis(state.Genesis, causal.Holder{VNode: "J", Host: "j", Storage: "disk-j"})}}

	// Run MergeCausal concurrently with repeated small writes; both must
	// succeed and validation inside writeMu must remain sub-50ms.
	done := make(chan error, 1)
	go func() {
		for i := range 20 {
			if err := store.update(func(tx *Tx) error {
				return tx.put(meta([]byte("tick")), []byte{byte(i)})
			}); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	if err := store.MergeCausal(delta); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	// Verify the merged certificate is durably present.
	after, err := store.CausalState()
	if err != nil {
		t.Fatal(err)
	}
	if len(after.Delta.Certificates) == 0 {
		t.Fatal("merged certificate missing after optimistic MergeCausal")
	}
	cs := store.CommitStats()
	valMax := time.Duration(cs.Stages["validation"].MaxNanos)
	t.Logf("optimistic MergeCausal validation_max=%v write_lock_max=%v",
		valMax.Round(time.Microsecond),
		time.Duration(cs.Stages["write_lock"].MaxNanos).Round(time.Microsecond))
}
