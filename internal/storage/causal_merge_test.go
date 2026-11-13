package storage

import (
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
	bolt "go.etcd.io/bbolt"
)

func TestConcurrentKnowledgeMergeCommitsOnceAndNeverInstallsAuthority(t *testing.T) {
	store, err := OpenWithOptions(filepath.Join(t.TempDir(), "merge.db"), "D", "test", 1<<24, Options{NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	holder, _ := store.CausalHolder("D")
	genesis := causal.Genesis{Cluster: "test", Holder: holder}
	if err := store.InitCausal(protocol.VNodeDescriptor{Name: "D", ID: protocol.ID{1}}, genesis); err != nil {
		t.Fatal(err)
	}
	delta := causal.TopologyDelta{Certificates: []causal.Certificate{{Cluster: "test", Operation: "learned", Previous: genesis.Token(), From: holder, Outputs: []causal.Grant{{Holder: causal.Holder{VNode: "J", Host: "J", Storage: "disk-j"}}}}}}
	version := func() int {
		var id int
		if err := store.db.View(func(tx *bolt.Tx) error { id = tx.ID(); return nil }); err != nil {
			t.Fatal(err)
		}
		return id
	}
	before := version()
	// Hold the writer while concurrent callers preflight the same unknown bundle.
	blocked, err := store.db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	var wait sync.WaitGroup
	started := make(chan struct{}, 32)
	failures := make(chan error, 32)
	for range 32 {
		wait.Add(1)
		go func() { defer wait.Done(); started <- struct{}{}; failures <- store.MergeCausal(delta) }()
	}
	for range 32 {
		<-started
	}
	time.Sleep(30 * time.Millisecond)
	if err := blocked.Rollback(); err != nil {
		t.Fatal(err)
	}
	wait.Wait()
	close(failures)
	for err := range failures {
		if err != nil {
			t.Fatal(err)
		}
	}
	if after := version(); after != before+1 {
		t.Fatalf("duplicate knowledge committed %d transactions, want one", after-before)
	}
	// A learned successor consumes the previous grant but does not install bytes
	// or its replacement token. No routing/cache optimization may bypass that.
	_, _, _, err = store.ApplyRecord("forbidden", Record{Collection: "Demo000000000000", Location: "a", ID: "row"})
	if !errors.Is(err, ErrNotReady) && !errors.Is(err, ErrNotOwner) {
		t.Fatalf("gossip installed write authority: %v", err)
	}
	if err := store.MergeCausal(delta); err != nil {
		t.Fatal(err)
	}
	if after := version(); after != before+1 {
		t.Fatal("known replay produced a commit")
	}
	zone, _ := protocol.NewZoneKey("Demo000000000000", "a")
	old := causal.TopologyDelta{ZoneTransfers: []causal.ZoneTransfer{{DataDigest: causal.Hash("fixture frozen bytes"), Operation: "learned", Zone: zone, From: holder, To: causal.Holder{VNode: "J", Host: "J", Storage: "disk-j"}}}}
	if err := store.MergeCausal(old); err != nil {
		t.Fatalf("valid historical proof refused: %v", err)
	}
	if after := version(); after != before+1 {
		t.Fatal("dominated historical proof forced a rewrite")
	}
}
