package indexus

import (
	"context"
	"fmt"
	"testing"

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
			for _, edge := range n.mesh.edges {
				if edge.cancel != nil {
					edge.cancel()
				}
			}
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
