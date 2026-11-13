package storage

import (
	"path/filepath"
	"testing"

	bolt "go.etcd.io/bbolt"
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
		_ = store.db.View(func(tx *bolt.Tx) error { id = tx.ID(); return nil })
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
