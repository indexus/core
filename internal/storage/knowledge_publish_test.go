package storage

import (
	"path/filepath"
	"testing"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
)

// REM-121: after a merge, readers of the new version find the merged facts:
// the first of them no longer re-validates the whole history under rowsMu.
func TestMergePublishesKnowledgeForReaders(t *testing.T) {
	store, err := OpenWithOptions(filepath.Join(t.TempDir(), "publish.db"), "D", "test", 1<<24, Options{NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	holder, _ := store.CausalHolder("D")
	genesis := causal.Genesis{Cluster: "test", Holder: holder}
	if err := store.InitCausal(protocol.VNodeDescriptor{Name: "D", ID: protocol.ID{1}}, genesis); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CausalRouting(); err != nil {
		t.Fatal(err)
	}
	delta := causal.TopologyDelta{Certificates: []causal.Certificate{{Cluster: "test", Operation: "learned", Previous: genesis.Token(), From: holder, Outputs: []causal.Grant{{Holder: causal.Holder{VNode: "J", Host: "J", Storage: "disk-j"}}}}}}
	if err := store.MergeCausal(delta); err != nil {
		t.Fatal(err)
	}
	before := knowledgeRebuilds.Load()
	for range 3 {
		if _, err := store.CausalRouting(); err != nil {
			t.Fatal(err)
		}
	}
	if n := knowledgeRebuilds.Load() - before; n != 0 {
		t.Fatalf("readers rebuilt the knowledge %d times after a merge", n)
	}
}
