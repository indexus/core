package indexus

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/indexus/go-indexus-core/internal/mesh"
	"github.com/indexus/go-indexus-core/internal/storage"
)

func TestBoundaryDiscoveryRepairsUnseenChildWhenPushesAreLost(t *testing.T) {
	descriptors := []VNodeDescriptor{{ID: ID{16}}, {ID: ID{144}}}
	for i := range descriptors {
		descriptors[i].Name = EncodeName(descriptors[i].ID)
	}
	f := newReadPhaseFixture(t, descriptors, false, false)
	ctx := context.Background()
	if err := f.nodes[1].JoinCausalCluster(ctx); err != nil {
		t.Fatal(err)
	}
	if err := f.services[0].Sync(ctx, []string{f.services[1].Self.Host}); err != nil {
		t.Fatal(err)
	}
	for _, n := range f.nodes {
		if err := n.meshRefreshView(); err != nil {
			t.Fatal(err)
		}
	}
	const collection = "0000000000000001"
	root, _ := NewZoneKey(collection, "@")
	owner, _ := f.nodes[0].mesh.currentView().OwnerName(root.ID)
	parent, child := f.nodes[0], f.nodes[1]
	if parent.Name() != owner {
		parent, child = child, parent
	}
	location := ""
	for _, candidate := range ChildCandidates(BASE64, "@") {
		z, _ := NewZoneKey(collection, candidate)
		if name, _ := child.mesh.currentView().OwnerName(z.ID); name == child.Name() {
			location = candidate
			break
		}
	}
	if location == "" {
		t.Fatal("missing remote child")
	}
	// A discovery poll must repair even a child the parent has never retained.
	// Deliberately lose every push; do not feed a known-child list to the poll.
	f.net.before = func(request mesh.Request) error {
		if request.Kind == mesh.KindSummaryContribute {
			return fmt.Errorf("injected lost push")
		}
		return nil
	}
	t.Cleanup(func() {
		for _, n := range f.nodes {
			n.mesh.summaryMu.Lock()
			n.meshStopFlushLocked()
			n.mesh.summaryMu.Unlock()
		}
	})
	for i := 0; i < 3; i++ {
		record := storage.Record{Collection: collection, Location: location, ID: fmt.Sprint(i), Metrics: []float64{7}}
		if _, err := child.MeshData(ctx, mesh.Request{Kind: "write", RequestID: fmt.Sprint(i), Record: &record}); err != nil {
			t.Fatal(err)
		}
	}
	if got := parent.summaryOwned(collection, "@").Count(); got != 0 {
		t.Fatalf("push was not lost: %d", got)
	}
	if err := parent.meshPollRemoteHosts(); err != nil {
		t.Fatal(err)
	}
	if got := parent.summaryOwned(collection, "@"); got.Count() != 3 || got.Metric(0) != 21 {
		t.Fatalf("discovery did not repair root: %v", got)
	}
}

// An idle node polls its peers' boundaries less and less often; a write or an
// accepted contribution brings the poll back to its short cadence.
func TestBoundaryPollBacksOffWhileIdle(t *testing.T) {
	descriptors := []VNodeDescriptor{{ID: ID{16}}, {ID: ID{144}}}
	for i := range descriptors {
		descriptors[i].Name = EncodeName(descriptors[i].ID)
	}
	f := newReadPhaseFixture(t, descriptors, false, false)
	ctx := context.Background()
	if err := f.nodes[1].JoinCausalCluster(ctx); err != nil {
		t.Fatal(err)
	}
	if err := f.services[0].Sync(ctx, []string{f.services[1].Self.Host}); err != nil {
		t.Fatal(err)
	}
	polls := 0
	f.net.before = func(request mesh.Request) error {
		if request.Kind == mesh.KindSummaryGet {
			polls++
		}
		return nil
	}
	n := f.nodes[0]
	// The authority change keeps the short cadence for a few ticks.
	for i := 0; i <= summaryFullTicksAfterChange; i++ {
		if err := n.meshReconcileSummariesContext(ctx, false); err != nil {
			t.Fatal(err)
		}
	}
	elapse := func() {
		n.mesh.summaryMu.Lock()
		n.mesh.lastReconcile = time.Now().Add(-n.mesh.pollEvery - time.Millisecond)
		n.mesh.summaryMu.Unlock()
	}
	cadence := func() time.Duration {
		n.mesh.summaryMu.Lock()
		defer n.mesh.summaryMu.Unlock()
		return n.mesh.pollEvery
	}
	start := cadence()
	for i := 0; i < 8; i++ {
		elapse()
		if err := n.meshReconcileSummariesContext(ctx, false); err != nil {
			t.Fatal(err)
		}
	}
	if got := cadence(); got != summaryBoundaryReconcileIdleMax || start >= got {
		t.Fatalf("idle cadence %v after starting at %v, want %v", got, start, summaryBoundaryReconcileIdleMax)
	}
	before := polls
	if err := n.meshReconcileSummariesContext(ctx, false); err != nil {
		t.Fatal(err)
	}
	if polls != before {
		t.Fatal("polled again before the idle cadence elapsed")
	}
	n.mesh.lastWrite.Store(time.Now().UnixNano())
	n.mesh.summaryMu.Lock()
	n.mesh.lastReconcile = time.Now().Add(-summaryBoundaryReconcileEvery - time.Millisecond)
	n.mesh.summaryMu.Unlock()
	if err := n.meshReconcileSummariesContext(ctx, false); err != nil {
		t.Fatal(err)
	}
	if polls == before {
		t.Fatal("a write did not bring the poll back to its short cadence")
	}
}
