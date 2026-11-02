package indexus

import (
	"context"
	"fmt"
	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/mesh"
	"github.com/indexus/go-indexus-core/internal/storage"
	"math"
	"testing"
)

func TestSummaryChildRuntimeRestartConvergesWithRetainedParent(t *testing.T) {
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
	rootOwner, _ := f.nodes[0].mesh.currentView().OwnerName(root.ID)
	var parent, child *Node
	for _, n := range f.nodes {
		if n.Name() == rootOwner {
			parent = n
		} else {
			child = n
		}
	}
	location := ""
	for _, candidate := range ChildCandidates(BASE64, "@") {
		z, _ := NewZoneKey(collection, candidate)
		owner, _ := child.mesh.currentView().OwnerName(z.ID)
		if owner == child.Name() {
			location = candidate
			break
		}
	}
	if location == "" {
		t.Fatal("missing cross-node edge")
	}
	for i := 0; i < 10; i++ {
		record := storage.Record{Collection: collection, Location: location, ID: fmt.Sprint(i), Metrics: []float64{1}}
		if _, err := child.MeshData(ctx, mesh.Request{Kind: "write", RequestID: fmt.Sprint(i), Record: &record}); err != nil {
			t.Fatal(err)
		}
	}
	oldWire := child.meshExportWire(collection, []string{location}, "")
	if len(oldWire) != 1 {
		t.Fatalf("old wire count=%d", len(oldWire))
	}
	if err := parent.meshAcceptWire(oldWire[0]); err != nil {
		t.Fatal(err)
	}
	if got := parent.summaryOwned(collection, "@").Count(); got != 10 {
		t.Fatalf("old parent count=%d", got)
	}
	oldService := child.mesh.service
	fresh, err := NewNode(child.settings, testNewContact, nil)
	if err != nil {
		t.Fatal(err)
	}
	freshService := &mesh.Service{Store: oldService.Store, Self: oldService.Self, VNode: oldService.VNode, Peers: f.net}
	if err = fresh.EnableCausalCluster(freshService); err != nil {
		t.Fatal(err)
	}
	f.net.nodes[freshService.Self.Host] = fresh
	defer func() {
		for _, n := range []*Node{parent, child, fresh} {
			n.mesh.summaryMu.Lock()
			for _, edge := range n.mesh.edges {
				if edge.cancel != nil {
					edge.cancel()
				}
			}
			n.mesh.summaryMu.Unlock()
		}
	}()
	if !fresh.meshEnsureSummary() {
		t.Fatal("fresh inventory fold failed")
	}
	record := storage.Record{Collection: collection, Location: location, ID: "after-restart", Metrics: []float64{1}}
	if _, err = fresh.MeshData(ctx, mesh.Request{Kind: "write", RequestID: "after-restart", Record: &record}); err != nil {
		t.Fatal(err)
	}
	freshWire := fresh.meshExportWire(collection, []string{location}, "")
	if len(freshWire) != 1 {
		t.Fatal("missing fresh summary")
	}
	if oldWire[0].Holder != freshWire[0].Holder || oldWire[0].Generation != freshWire[0].Generation {
		t.Fatal("restart changed authority identity; test requires same holder/generation")
	}
	for i := 0; i < 3; i++ {
		if err = parent.meshPollKnownChildren(); err != nil {
			t.Fatal(err)
		}
		if err = parent.meshPollRemoteHosts(); err != nil {
			t.Fatal(err)
		}
	}
	inventory, err := parent.mesh.service.QueryPrefix(ctx, collection, location)
	if err != nil {
		t.Fatal(err)
	}
	rows := 0
	for _, s := range inventory {
		rows += len(s.Records)
	}
	parentCount := parent.summaryOwned(collection, "@").Count()
	t.Logf("old summary rev=%d gen=%d count=%d; restarted summary rev=%d gen=%d count=%d; after3 known+discovery polls parent=%d exactInventory=%d sameHolder=%v", oldWire[0].Revision, oldWire[0].Generation, oldWire[0].Count, freshWire[0].Revision, freshWire[0].Generation, freshWire[0].Count, parentCount, rows, oldWire[0].Holder == freshWire[0].Holder)
	if rows != 11 || freshWire[0].Count != 11 || parentCount != 11 {
		t.Fatal("parent failed to converge after child runtime restart")
	}
	if freshWire[0].Epoch <= oldWire[0].Epoch || freshWire[0].Revision >= oldWire[0].Revision {
		t.Fatal("test must exercise a new epoch with a lower volatile revision")
	}
	// Old incarnation messages remain stale even if their revision is higher.
	if err = parent.meshAcceptWire(oldWire[0]); err != nil {
		t.Fatal(err)
	}
	if err = parent.meshAcceptWire(freshWire[0]); err != nil {
		t.Fatal(err)
	}
	if got := parent.summaryOwned(collection, "@").Count(); got != 11 {
		t.Fatalf("old epoch or duplicate changed parent: %d", got)
	}
}
func TestSummaryDelayedOldPhysicalContributionCannotRollbackAfterMove(t *testing.T) {
	descriptors := []VNodeDescriptor{{ID: ID{16}}, {ID: ID{144}}, {ID: ID{144}}}
	for i := range descriptors {
		descriptors[i].Name = EncodeName(descriptors[i].ID)
	}
	f := newReadPhaseFixture(t, descriptors, false, false)
	ctx := context.Background()
	defer func() {
		for _, n := range f.nodes {
			n.mesh.summaryMu.Lock()
			for _, edge := range n.mesh.edges {
				if edge.cancel != nil {
					edge.cancel()
				}
			}
			n.mesh.summaryMu.Unlock()
		}
	}()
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
	parent, oldChild, newChild := f.nodes[0], f.nodes[1], f.nodes[2]
	const collection = "0000000000000001"
	if !parent.meshOwnsHere(collection, "@") {
		t.Fatal("fixture root not on parent")
	}
	location := ""
	for _, candidate := range ChildCandidates(BASE64, "@") {
		if oldChild.meshOwnsHere(collection, candidate) {
			location = candidate
			break
		}
	}
	if location == "" {
		t.Fatal("no child location")
	}
	record := storage.Record{Collection: collection, Location: location, ID: "before", Metrics: []float64{10}}
	if _, err := oldChild.MeshData(ctx, mesh.Request{Kind: "write", RequestID: "before", Record: &record}); err != nil {
		t.Fatal(err)
	}
	oldWire := oldChild.meshExportWire(collection, []string{location}, "")[0]
	if err := parent.meshAcceptWire(oldWire); err != nil {
		t.Fatal(err)
	}
	if err := f.services[2].ReceiveMove(ctx, f.services[1].Self.Host); err != nil {
		t.Fatal(err)
	}
	if err := f.services[0].Sync(ctx, []string{f.services[2].Self.Host}); err != nil {
		t.Fatal(err)
	}
	for _, n := range f.nodes {
		if err := n.meshRefreshView(); err != nil {
			t.Fatal(err)
		}
	}
	if !newChild.meshEnsureSummary() {
		t.Fatal("new placement fold failed")
	}
	record.ID = "after"
	record.Metrics = []float64{1}
	if _, err := newChild.MeshData(ctx, mesh.Request{Kind: "write", RequestID: "after", Record: &record}); err != nil {
		t.Fatal(err)
	}
	if _, err := newChild.meshFoldOnAuthorityChange(true); err != nil {
		t.Fatal(err)
	}
	newWire := newChild.meshExportWire(collection, []string{location}, "")[0]
	if oldWire.Holder.VNode != newWire.Holder.VNode || oldWire.Holder.Storage == newWire.Holder.Storage {
		t.Fatal("test requires a real MOVE preserving vnode and replacing storage")
	}
	if err := parent.meshAcceptWire(newWire); err != nil {
		t.Fatal(err)
	}
	if got := parent.summaryOwned(collection, "@").Count(); got != 2 {
		t.Fatalf("new placement count=%d oldwire=%+v newwire=%+v parent=%+v", got, oldWire, newWire, parent.mesh.zones[Key{Collection: collection, Location: "@"}])
	}
	snapshot, err := parent.mesh.service.Store.CausalRouting()
	if err != nil {
		t.Fatal(err)
	}
	placement, _, err := snapshot.Placement(newWire.Holder.VNode)
	if err != nil {
		t.Fatal(err)
	}
	if placement.Storage != newWire.Holder.Storage {
		t.Fatal("parent does not know current storage")
	}
	// Deliver an authentic old contribution after the MOVE through the service
	// and Node MeshData dispatcher, with valid current metadata piggybacked.
	if _, err := f.services[1].Exchange(ctx, f.services[0].Self.Host, mesh.Request{Kind: mesh.KindSummaryContribute, Contribution: &oldWire}); err != nil {
		t.Fatal(err)
	}
	got := parent.summaryOwned(collection, "@").Count()
	t.Logf("current placement storage=%s; old wire storage=%s new wire storage=%s; correct count=2 parent after delayed old message=%d; revision old/new=%d/%d", placement.Storage, oldWire.Holder.Storage, newWire.Holder.Storage, got, oldWire.Revision, newWire.Revision)
	if got != 2 {
		t.Fatal("old physical holder rolled back the current placement summary")
	}
	if _, err := f.services[2].Exchange(ctx, f.services[0].Self.Host, mesh.Request{Kind: mesh.KindSummaryContribute, Contribution: &newWire}); err != nil {
		t.Fatal(err)
	}
	if parent.summaryOwned(collection, "@").Count() != 2 {
		t.Fatal("duplicate contribution changed parent")
	}
}

func TestSummaryEpochOrdersNewIncarnationBeforeVolatileCounters(t *testing.T) {
	zone := &summaryZone{children: map[string]summaryContribution{}}
	holder := causal.Holder{VNode: "child", Storage: "same-durable-disk", Host: "same-host"}
	makeVersion := func(epoch, generation, revision uint64, count int) summaryContribution {
		return summaryContribution{epoch: epoch, generation: generation, revision: revision, holder: holder, value: NewAbelian(count, nil)}
	}
	if !acceptChild(zone, "a", makeVersion(1, 100, 100, 10)) {
		t.Fatal("first version rejected")
	}
	if !acceptChild(zone, "a", makeVersion(2, 0, 1, 11)) {
		t.Fatal("new incarnation with lower volatile counters rejected")
	}
	if acceptChild(zone, "a", makeVersion(1, math.MaxUint64, math.MaxUint64, 99)) {
		t.Fatal("older incarnation resurrected a value")
	}
	if acceptChild(zone, "a", makeVersion(2, 0, 1, 99)) {
		t.Fatal("duplicate incarnation/version replaced a value")
	}
	if !acceptChild(zone, "a", makeVersion(2, 1, 1, 12)) {
		t.Fatal("new generation rejected")
	}
	if acceptChild(zone, "a", makeVersion(2, 0, math.MaxUint64, 99)) {
		t.Fatal("older generation resurrected a value")
	}
	if got := zone.children["a"].value.Count(); got != 12 {
		t.Fatalf("count=%d", got)
	}
}

func TestSummaryHolderValidationUsesCertifiedPhysicalPlacement(t *testing.T) {
	node := newNodeOn(t, 64)
	current := node.mesh.service.Self
	if !node.meshChildHolderCurrent("demo", "aa", current) {
		t.Fatal("current certified holder rejected")
	}
	for _, field := range []string{"host", "storage", "vnode"} {
		t.Run(field, func(t *testing.T) {
			stale := current
			switch field {
			case "host":
				stale.Host += "-old"
			case "storage":
				stale.Storage += "-old"
			case "vnode":
				stale.VNode += "-old"
			}
			if node.meshChildHolderCurrent("demo", "aa", stale) {
				t.Fatalf("non-current %s accepted", field)
			}
		})
	}
}
