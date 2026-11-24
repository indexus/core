package storage

import (
	"fmt"
	"github.com/indexus/go-indexus-core/internal/tree"
	"path/filepath"
	"testing"
)

// Maintenance asks to collect every installed transfer on each tick. With no
// staged bytes left that must not commit: a commit every tick voids the caches
// keyed by the transaction id and made an idle node rescan all its zones.
func TestCollectTransferredWithoutStagedBytesDoesNotCommit(t *testing.T) {
	store := openTestData(t, filepath.Join(t.TempDir(), "idle.db"), "D")
	defer store.Close()
	initTestCausal(t, store)
	txid := func() int {
		var id int
		_ = store.view(func(tx *Tx) error { id = tx.ID(); return nil })
		return id
	}
	before := txid()
	for range 3 {
		if err := store.CollectTransferred("handoff:done"); err != nil {
			t.Fatal(err)
		}
	}
	if after := txid(); after != before {
		t.Fatalf("collecting nothing committed %d transactions", after-before)
	}
}

// When an installed transfer holds an exact multiple of collectBatchZones
// (256) rows, CollectTransferred must still run the final last=true step to
// drop transfer snapshots and compact the transfer entry.
func TestCollectTransferredExactBatchMultipleRunsFinalStep(t *testing.T) {
	store := openTestData(t, filepath.Join(t.TempDir(), "exact256.db"), "D")
	defer store.Close()
	initTestCausal(t, store)

	op := "handoff:exact256"
	if err := store.updateCausal(func(tx *Tx, state CausalState) error {
		tr := CausalTransfer{Installed: true}
		tr.Certificate.Operation = op
		tr.Certificate.From.VNode = "D"
		tr.ZonesFrozen = true
		state.Transfers[op] = tr
		for i := range collectBatchZones {
			z, err := tree.NewZoneKey("aaaaaaaaaaaaaaaa", fmt.Sprintf("A%04d", i))
			if err != nil {
				return err
			}
			if err := tx.put(key(transferBucket, []byte(op), zoneBytes(z)), []byte(`{}`)); err != nil {
				return err
			}
		}
		return writeCausal(tx, state)
	}); err != nil {
		t.Fatal(err)
	}

	if err := store.CollectTransferred(op); err != nil {
		t.Fatal(err)
	}
	st, err := store.CausalState()
	if err != nil {
		t.Fatal(err)
	}
	if tr, ok := st.Transfers[op]; ok && tr.ZonesFrozen {
		t.Fatalf("transfer %s not compacted after exact %d-zone collect: ZonesFrozen still true", op, collectBatchZones)
	}
}

// A restart between the last batch and the final step leaves an installed
// transfer with no rows and its fence flags still set. The next collection
// must finish it from the durable state, then commit nothing more.
func TestCollectTransferredFinishesAfterRestartBeforeFinalStep(t *testing.T) {
	path := filepath.Join(t.TempDir(), "resume.db")
	store := openTestData(t, path, "D")
	initTestCausal(t, store)
	op := "handoff:resume"
	if err := store.updateCausal(func(tx *Tx, state CausalState) error {
		tr := CausalTransfer{Installed: true, ZonesFrozen: true}
		tr.Certificate.Operation = op
		tr.Certificate.From.VNode = "D"
		state.Transfers[op] = tr
		return writeCausal(tx, state)
	}); err != nil {
		t.Fatal(err)
	}
	store.Close()
	store = openTestData(t, path, "D")
	defer store.Close()

	if err := store.CollectTransferred(op); err != nil {
		t.Fatal(err)
	}
	st, err := store.CausalState()
	if err != nil {
		t.Fatal(err)
	}
	if st.Transfers[op].ZonesFrozen {
		t.Fatal("final step skipped after a restart: ZonesFrozen still set")
	}
	txid := func() int {
		var id int
		_ = store.view(func(tx *Tx) error { id = tx.ID(); return nil })
		return id
	}
	before := txid()
	for range 3 {
		if err := store.CollectTransferred(op); err != nil {
			t.Fatal(err)
		}
	}
	if after := txid(); after != before {
		t.Fatalf("a finished transfer committed %d more transactions", after-before)
	}
}

// LastTransferStep moves on an updateCausal commit that writes, and not on
// one that changes nothing: a stalled transfer polled every tick must not
// look alive to autoscale.
func TestLastTransferStepCountsOnlyCommitsThatWrite(t *testing.T) {
	store := openTestData(t, filepath.Join(t.TempDir(), "step.db"), "D")
	defer store.Close()
	initTestCausal(t, store)
	before := store.LastTransferStep()
	if err := store.updateCausal(func(*Tx, CausalState) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if got := store.LastTransferStep(); !got.Equal(before) {
		t.Fatalf("an empty updateCausal moved LastTransferStep from %v to %v", before, got)
	}
	op := "handoff:step"
	if err := store.updateCausal(func(tx *Tx, state CausalState) error {
		tr := CausalTransfer{}
		tr.Certificate.Operation = op
		state.Transfers[op] = tr
		return writeCausal(tx, state)
	}); err != nil {
		t.Fatal(err)
	}
	if got := store.LastTransferStep(); !got.After(before) {
		t.Fatalf("a writing updateCausal left LastTransferStep at %v", got)
	}
}
