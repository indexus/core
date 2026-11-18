package storage

import (
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
)

// REM-121: merges that wait for the writer are grouped into one transaction.
// Here 32 gossip bundles, each a different prefix of one certificate chain,
// arrive while the writer is busy: they cost one commit, and the store ends
// knowing the whole chain.
func TestConcurrentDistinctMergesShareOneCommit(t *testing.T) {
	store, err := OpenWithOptions(filepath.Join(t.TempDir(), "group.db"), "D", "test", 1<<24, Options{NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	holder, _ := store.CausalHolder("D")
	genesis := causal.Genesis{Cluster: "test", Holder: holder}
	if err := store.InitCausal(protocol.VNodeDescriptor{Name: "D", ID: protocol.ID{1}}, genesis); err != nil {
		t.Fatal(err)
	}
	const n = 32
	var chain []causal.Certificate
	previous, from := genesis.Token(), holder
	for i := range n {
		to := causal.Holder{VNode: fmt.Sprint("J", i), Host: fmt.Sprint("J", i), Storage: fmt.Sprint("disk-j", i)}
		c := causal.Certificate{Cluster: "test", Operation: fmt.Sprint("learned-", i), Previous: previous, From: from, Outputs: []causal.Grant{{Holder: to}}}
		chain = append(chain, c)
		previous, from = causal.Token{Certificate: c.Digest(), Index: 0}, to
	}
	version := func() int {
		var id int
		if err := store.view(func(tx *Tx) error { id = tx.ID(); return nil }); err != nil {
			t.Fatal(err)
		}
		return id
	}
	before, groups := version(), mergeGroups.Load()
	store.writeMu.Lock()
	var wait sync.WaitGroup
	failures := make(chan error, n)
	for i := range n {
		wait.Add(1)
		go func() {
			defer wait.Done()
			failures <- store.MergeCausal(causal.TopologyDelta{Certificates: chain[:i+1]})
		}()
	}
	time.Sleep(100 * time.Millisecond) // every caller is queued behind the writer
	store.writeMu.Unlock()
	wait.Wait()
	close(failures)
	for err := range failures {
		if err != nil {
			t.Fatal(err)
		}
	}
	const oneMerge = 3 // the knowledge, control and control version rows
	if after := version(); after != before+oneMerge {
		t.Fatalf("32 queued merges changed %d rows, want the %d of one commit", after-before, oneMerge)
	}
	if g := mergeGroups.Load() - groups; g > 2 {
		t.Fatalf("%d merge transactions for 32 queued merges", g)
	}
	state, err := store.CausalState()
	if err != nil {
		t.Fatal(err)
	}
	if got := len(state.Delta.Certificates); got != n {
		t.Fatalf("store knows %d certificates, want %d", got, n)
	}
}

// A group holding one invalid bundle falls back to merging one by one: the
// valid bundles land and only the invalid caller gets an error.
func TestMergeGroupWithInvalidBundleFallsBack(t *testing.T) {
	store, err := OpenWithOptions(filepath.Join(t.TempDir(), "fallback.db"), "D", "test", 1<<24, Options{NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	holder, _ := store.CausalHolder("D")
	genesis := causal.Genesis{Cluster: "test", Holder: holder}
	if err := store.InitCausal(protocol.VNodeDescriptor{Name: "D", ID: protocol.ID{1}}, genesis); err != nil {
		t.Fatal(err)
	}
	good := causal.TopologyDelta{Certificates: []causal.Certificate{{Cluster: "test", Operation: "good", Previous: genesis.Token(), From: holder, Outputs: []causal.Grant{{Holder: causal.Holder{VNode: "J", Host: "J", Storage: "disk-j"}}}}}}
	bad := causal.TopologyDelta{Certificates: []causal.Certificate{{Cluster: "other-cluster", Operation: "bad", Previous: causal.Token{Index: 7}, From: holder, Outputs: []causal.Grant{{Holder: causal.Holder{VNode: "K", Host: "K", Storage: "disk-k"}}}}}}
	store.writeMu.Lock()
	results := make(chan [2]any, 2)
	for name, d := range map[string]causal.TopologyDelta{"good": good, "bad": bad} {
		go func() { results <- [2]any{name, store.MergeCausal(d)} }()
	}
	time.Sleep(100 * time.Millisecond)
	store.writeMu.Unlock()
	got := map[string]error{}
	for range 2 {
		r := <-results
		err, _ := r[1].(error)
		got[r[0].(string)] = err
	}
	if got["good"] != nil {
		t.Fatalf("the valid bundle failed with its invalid neighbour: %v", got["good"])
	}
	if got["bad"] == nil {
		t.Fatal("the invalid bundle was accepted")
	}
	state, _ := store.CausalState()
	if len(state.Delta.Certificates) != 1 || state.Delta.Certificates[0].Operation != "good" {
		t.Fatalf("store knows %+v", state.Delta.Certificates)
	}
}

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
