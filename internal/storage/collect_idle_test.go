package storage

import (
	"fmt"
	"path/filepath"
	"testing"

	"github.com/indexus/go-indexus-core/internal/protocol"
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
			z, err := protocol.NewZoneKey("aaaaaaaaaaaaaaaa", fmt.Sprintf("A%04d", i))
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
