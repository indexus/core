package indexus

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/mesh"
	"github.com/indexus/go-indexus-core/internal/storage"
	"github.com/indexus/go-indexus-core/internal/tree"
)

func TestAcceptChildIgnoresDuplicateAndOlderRevision(t *testing.T) {
	zone := &summaryZone{owned: true}
	first := summaryContribution{revision: 2, generation: 1, holder: causal.Holder{VNode: "A"}, value: NewAbelian(3, []float64{3})}
	if !acceptChild(zone, "aa", first) {
		t.Fatal("first contribution must apply")
	}
	if acceptChild(zone, "aa", first) {
		t.Fatal("duplicate revision must be ignored")
	}
	older := first
	older.revision = 1
	older.value = NewAbelian(9, []float64{9})
	if acceptChild(zone, "aa", older) {
		t.Fatal("older revision must not resurrect a total")
	}
	if mustSummaryChild(t, zone, "aa").value.Count() != 3 {
		t.Fatalf("count=%d", mustSummaryChild(t, zone, "aa").value.Count())
	}
}

func TestAcceptChildNewerRevisionAndGenerationWin(t *testing.T) {
	zone := &summaryZone{owned: true}
	acceptChild(zone, "aa", summaryContribution{revision: 1, generation: 1, holder: causal.Holder{VNode: "A"}, value: NewAbelian(1, []float64{1})})
	newer := summaryContribution{revision: 2, generation: 1, holder: causal.Holder{VNode: "A"}, value: NewAbelian(4, []float64{4})}
	if !acceptChild(zone, "aa", newer) {
		t.Fatal("newer revision must replace")
	}
	staleAuthority := summaryContribution{revision: 9, generation: 0, holder: causal.Holder{VNode: "A"}, value: NewAbelian(99, []float64{99})}
	if acceptChild(zone, "aa", staleAuthority) {
		t.Fatal("older generation from the same holder must not resurrect totals")
	}
	// A different holder is only presented after the parent verified it is the
	// child's current owner; its revision counter restarts, so it replaces.
	handoff := summaryContribution{revision: 1, generation: 1, holder: causal.Holder{VNode: "B"}, value: NewAbelian(5, []float64{5})}
	if !acceptChild(zone, "aa", handoff) {
		t.Fatal("new holder must replace regardless of revision")
	}
	if mustSummaryChild(t, zone, "aa").value.Count() != 5 || mustSummaryChild(t, zone, "aa").holder.VNode != "B" {
		t.Fatalf("handoff=%v", mustSummaryChild(t, zone, "aa"))
	}
	if acceptChild(zone, "aa", summaryContribution{revision: 1, generation: 1, holder: causal.Holder{VNode: "B"}, value: NewAbelian(7, nil)}) {
		t.Fatal("duplicate from the new holder must be ignored")
	}
}

// Every interleaving of durable commits, exact deltas and inventory folds must
// count a row exactly once. Sequences are the zone's own mutation numbers.
func TestSummaryZoneSequencesKeepFoldAndDeltaIdempotent(t *testing.T) {
	one := func(n int) *Abelian { return NewAbelian(n, []float64{float64(n)}) }
	type step struct {
		fold bool
		seq  uint64
	}
	cases := map[string][]step{
		"delta then fold":              {{false, 1}, {false, 2}, {true, 2}},
		"fold then late delta":         {{true, 2}, {false, 1}, {false, 2}},
		"fold between commits":         {{false, 1}, {true, 1}, {false, 2}},
		"stale fold after newer delta": {{false, 1}, {false, 2}, {true, 1}, {true, 2}},
		"out of order deltas":          {{false, 2}, {false, 1}, {true, 2}},
		"duplicate delivery":           {{false, 1}, {true, 2}, {false, 2}, {false, 2}},
		// Two first writes into a zone both read a snapshot; the newer one
		// takes the lock first. The older snapshot must not replace it.
		"stale fold after newer fold": {{true, 2}, {false, 2}, {true, 1}, {false, 1}},
	}
	for name, steps := range cases {
		zone := &summaryZone{owned: true, direct: NewAbelian(0, nil)}
		for _, s := range steps {
			if s.fold {
				zone.applyFold(s.seq, one(int(s.seq))) // snapshot at seq holds rows 1..seq
			} else {
				zone.applyDelta(s.seq, NewAbelian(1, []float64{1}), nil)
			}
		}
		zone.recompute()
		if zone.total.Count() != 2 || zone.total.Metric(0) != 2 {
			t.Fatalf("%s: total=%v want 2 rows", name, zone.total)
		}
	}
}

func TestRecordDeltaCoversInsertReplaceDelete(t *testing.T) {
	add, remove := recordDelta(storage.Record{Metrics: []float64{3}}, nil)
	if add == nil || remove != nil || add.Count() != 1 || add.Metric(0) != 3 {
		t.Fatalf("insert add=%v remove=%v", add, remove)
	}
	old := storage.Record{Metrics: []float64{3}}
	add, remove = recordDelta(storage.Record{Metrics: []float64{5}}, &old)
	if add == nil || remove == nil || add.Metric(0) != 5 || remove.Metric(0) != 3 {
		t.Fatalf("replace add=%v remove=%v", add, remove)
	}
	add, remove = recordDelta(storage.Record{Deleted: true}, &old)
	if add != nil || remove == nil || remove.Count() != 1 {
		t.Fatalf("delete add=%v remove=%v", add, remove)
	}
	gone := storage.Record{Deleted: true}
	add, remove = recordDelta(storage.Record{Deleted: true}, &gone)
	if add != nil || remove != nil {
		t.Fatalf("re-delete add=%v remove=%v", add, remove)
	}
}

func TestSummaryZoneRecomputeIsReplaceNotDelta(t *testing.T) {
	zone := &summaryZone{owned: true, direct: NewAbelian(1, []float64{1})}
	acceptChild(zone, "a", summaryContribution{revision: 1, generation: 1, value: NewAbelian(2, []float64{2})})
	zone.recompute()
	if zone.total.Count() != 3 {
		t.Fatalf("count=%d want 3", zone.total.Count())
	}
	acceptChild(zone, "a", summaryContribution{revision: 2, generation: 1, value: NewAbelian(2, []float64{2})})
	zone.recompute()
	if zone.total.Count() != 3 {
		t.Fatalf("duplicate replace counted twice: %d", zone.total.Count())
	}
	acceptChild(zone, "a", summaryContribution{revision: 3, generation: 1, value: NewAbelian(0, nil)})
	zone.recompute()
	if zone.total.Count() != 1 || zone.total.Metric(0) != 1 {
		t.Fatalf("zero child should leave direct only: %v", zone.total)
	}
}

func TestCoalesceDecisionIdleSendsImmediately(t *testing.T) {
	now := time.Unix(10, 0)
	send, wait := coalesceDecision(time.Time{}, now, time.Second)
	if !send || wait != 0 {
		t.Fatalf("idle send=%v wait=%s", send, wait)
	}
	send, wait = coalesceDecision(now.Add(-time.Second), now, time.Second)
	if !send || wait != 0 {
		t.Fatalf("window elapsed send=%v wait=%s", send, wait)
	}
	send, wait = coalesceDecision(now.Add(-400*time.Millisecond), now, time.Second)
	if send || wait != 600*time.Millisecond {
		t.Fatalf("coalesce send=%v wait=%s", send, wait)
	}
}

func TestCoalesceWriteRampMatchesModel(t *testing.T) {
	const step, window, writesEvery, writesFor = 10 * time.Millisecond, time.Second, 10 * time.Millisecond, 3500 * time.Millisecond
	var lastAttempt time.Time
	current, published, calls := 0, 0, 0
	start := time.Unix(0, 0)
	for elapsed := time.Duration(0); elapsed <= writesFor+window; elapsed += step {
		now := start.Add(elapsed)
		if elapsed < writesFor && elapsed%writesEvery == 0 {
			current++
		}
		if current == published {
			continue
		}
		send, _ := coalesceDecision(lastAttempt, now, window)
		if send {
			published = current
			lastAttempt = now
			calls++
		}
	}
	if published != 350 {
		t.Fatalf("published=%d want 350", published)
	}
	if calls != 5 {
		t.Fatalf("calls=%d want 5", calls)
	}
}

type refusingTransport struct{ calls int }

func (r *refusingTransport) Exchange(context.Context, string, mesh.Request) (mesh.Response, error) {
	r.calls++
	return mesh.Response{}, errors.New("no network expected")
}

// A contribution whose parent resolves to this very vnode (the parent moved
// here between scheduling and send) is folded locally. The service's Handle
// ignores summary kinds, so routing it through Exchange would drop it while
// reporting success, and an empty parent zone would never be created.
func TestPushContributionToSelfIsAcceptedLocally(t *testing.T) {
	settings, err := NewSettings("AAAAAAAAAAAAAAAB", 21000, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	node, err := NewNode(settings, testNewContact, nil)
	if err != nil {
		t.Fatal(err)
	}
	store, err := storage.Open(filepath.Join(t.TempDir(), "data.db"), node.Name(), "test", 1<<26)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	holder, err := store.CausalHolder("http://self:1")
	if err != nil {
		t.Fatal(err)
	}
	vnode := VNodeDescriptor{Name: node.Name(), ID: FromSlice(node.ID())}
	if err := store.InitCausal(vnode, causal.Genesis{Cluster: "test", Holder: holder}); err != nil {
		t.Fatal(err)
	}
	peers := &refusingTransport{}
	if err := node.EnableCausalCluster(&mesh.Service{Store: store, Self: holder, VNode: vnode, Peers: peers}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"one", "two", "three"} {
		if _, err := store.Write(id, storage.Record{Collection: "Demo000000000000", Location: "aa", ID: id, Metrics: []float64{1}}); err != nil {
			t.Fatal(err)
		}
	}
	in := mesh.Contribution{Collection: "Demo000000000000", Location: "aa", Revision: 1, Holder: holder, Count: 3, Metrics: []float64{3}}
	if err := node.meshPushContribution(in); err != nil {
		t.Fatal(err)
	}
	if got := node.summaryOwned("Demo000000000000", "a"); got.Count() != 3 || got.Metric(0) != 3 {
		t.Fatalf("parent after self push: %v", got)
	}
	if got := node.summaryOwned("Demo000000000000", "@"); got.Count() != 3 {
		t.Fatalf("root after self push: %v", got)
	}
	if peers.calls != 0 {
		t.Fatalf("self push used the network %d times", peers.calls)
	}

	// A drill must read that summary. The compact cache projects the skipped
	// unary prefix; every record sits at aa, so the root names it aa.
	_, set, err := node.meshGet(context.Background(), "Demo000000000000", "@", true, false)
	if err != nil {
		t.Fatal(err)
	}
	if set == nil || set.Count() != 3 {
		t.Fatalf("root set count=%v", set)
	}
	child, ok := set.Get("aa")
	if !ok || child.Count() != 3 || child.Metric(0) != 3 || len(set.List()) != 1 {
		t.Fatalf("root child aa: ok=%v value=%v", ok, child)
	}
	_, nested, err := node.meshGet(context.Background(), "Demo000000000000", "a", true, false)
	if err != nil {
		t.Fatal(err)
	}
	leaf, ok := nested.Get("aa")
	if !ok || leaf.Count() != 3 {
		t.Fatalf("child aa: ok=%v value=%v", ok, leaf)
	}
}

// After a topology change the children of a moved parent did not change, so
// only a re-push driven by the view change can reach the new parent owner
// before the slow poll does. Zones whose parent owner did not move stay quiet.
func TestRepushBoundariesMarksOnlyMovedParentEdges(t *testing.T) {
	// This vnode's ID is exactly the zone id of leaf "aa", so it keeps that
	// leaf whatever else joins; J's ID is exactly the zone id of parent "a".
	leafA, err := NewZoneKey("Demo000000000000", "aa")
	if err != nil {
		t.Fatal(err)
	}
	settings, err := NewSettings(EncodeName(leafA.ID), 0, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	node, err := NewNode(settings, testNewContact, nil)
	if err != nil {
		t.Fatal(err)
	}
	store, err := storage.Open(filepath.Join(t.TempDir(), "data.db"), node.Name(), "test", 1<<26)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	holder, err := store.CausalHolder("http://self:1")
	if err != nil {
		t.Fatal(err)
	}
	self := VNodeDescriptor{Name: node.Name(), ID: FromSlice(node.ID())}
	if err := store.InitCausal(self, causal.Genesis{Cluster: "test", Holder: holder}); err != nil {
		t.Fatal(err)
	}
	if err := node.EnableCausalCluster(&mesh.Service{Store: store, Self: holder, VNode: self, Peers: &refusingTransport{}}); err != nil {
		t.Fatal(err)
	}
	// Leaf "aa" (parent "a") and leaf "aab" (parent "aa"). Before: everything
	// is owned here. After: a vnode J whose ID is exactly the zone id of
	// parent "a" appears, so "a" moves to J; parent "aa" is this vnode's own
	// ID and stays here.
	for _, location := range []string{"aa", "aab"} {
		if err := node.New(&Item{Collection: "Demo000000000000", Location: location, Id: location, Metrics: []float64{1}}, "@", nil); err != nil {
			t.Fatal(err)
		}
	}
	previous := node.mesh.currentView()
	current := tree.NewView(0)
	if err := current.Add(self.Name, self.ID); err != nil {
		t.Fatal(err)
	}
	parentA, err := NewZoneKey("Demo000000000000", "a")
	if err != nil {
		t.Fatal(err)
	}
	if err := current.Add("J", parentA.ID); err != nil {
		t.Fatal(err)
	}
	if owner, _ := current.OwnerName(parentA.ID); owner != "J" {
		t.Fatalf("fixture: parent a owned by %s", owner)
	}
	if owner, _ := current.OwnerName(leafA.ID); owner != self.Name {
		t.Fatalf("fixture: leaf aa owned by %s", owner)
	}
	node.mesh.summaryMu.Lock()
	for _, edge := range node.mesh.edges {
		edge.pending = nil
	}
	node.mesh.summaryMu.Unlock()

	node.meshRepushBoundaries(previous, current)

	node.mesh.summaryMu.Lock()
	defer node.mesh.summaryMu.Unlock()
	if edge := node.mesh.edges[Key{Collection: "Demo000000000000", Location: "aa"}]; edge == nil || edge.pending == nil && !edge.stale {
		t.Fatal("leaf whose parent moved to J was not marked for re-push")
	}
	if edge := node.mesh.edges[Key{Collection: "Demo000000000000", Location: "aab"}]; edge != nil && (edge.pending != nil || edge.stale) {
		t.Fatal("leaf whose parent stayed local was re-pushed")
	}
}
