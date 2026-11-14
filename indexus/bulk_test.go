package indexus

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/indexus/go-indexus-core/internal/bulk"
	"github.com/indexus/go-indexus-core/internal/mesh"
	"github.com/indexus/go-indexus-core/internal/storage"
)

// A batch for the zones one node holds is installed there, counted in its
// summaries, and reaches the parent zone held by the other node in one push
// round: every boundary once, in batched contributions. A batch for zones
// the node does not hold is refused, and the same batch again changes
// nothing.
func TestBulkIngestReachesTheParentOnce(t *testing.T) {
	t.Setenv("INDEXUS_STORAGE_ENGINE", storage.EngineZonelog)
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
	t.Cleanup(func() {
		for _, n := range f.nodes {
			n.mesh.summaryMu.Lock()
			n.meshStopFlushLocked()
			n.mesh.summaryMu.Unlock()
		}
	})
	const collection = "0000000000000001"
	view := f.nodes[0].mesh.currentView()
	root, _ := NewZoneKey(collection, "@")
	rootOwner, _ := view.OwnerName(root.ID)
	parent, child := f.nodes[0], f.nodes[1]
	if parent.Name() != rootOwner {
		parent, child = child, parent
	}
	// Records in the depth-1 zones the child holds, three levels deep.
	var mine, theirs []bulk.Row
	for _, a := range ChildCandidates(BASE64, "@") {
		z, _ := NewZoneKey(collection, a)
		owner, _ := view.OwnerName(z.ID)
		for _, b := range ChildCandidates(BASE64, a)[:8] {
			row := bulk.Row{Location: b + "0", ID: "r", Metrics: []float64{1, 2}}
			if owner == child.Name() {
				mine = append(mine, row)
			} else {
				theirs = append(theirs, row)
			}
		}
	}
	pack := func(rows []bulk.Row) *bytes.Buffer {
		t.Helper()
		bulk.SortRows(rows)
		dir := t.TempDir()
		w, err := bulk.Create(dir, collection, "@", 2)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range rows {
			if err := w.Add(r); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := w.Close(); err != nil {
			t.Fatal(err)
		}
		var stream bytes.Buffer
		if err := bulk.Pack(&stream, dir); err != nil {
			t.Fatal(err)
		}
		return &stream
	}
	var pushMu sync.Mutex
	pushes, contributions := 0, 0
	f.net.before = func(r mesh.Request) error {
		if r.Kind == mesh.KindSummaryContribute {
			pushMu.Lock()
			pushes++
			contributions += len(r.Contributions)
			pushMu.Unlock()
		}
		return nil
	}
	if _, err := child.IngestBulk(ctx, pack(theirs), false); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("a batch for zones the other node holds: %v", err)
	}
	stream := pack(mine)
	again := bytes.NewReader(stream.Bytes())
	result, err := child.IngestBulk(ctx, stream, false)
	if err != nil || result.Records != int64(len(mine)) {
		t.Fatalf("%+v %v", result, err)
	}
	child.meshFlushPendingEdges()
	if got := child.summaryOwned(collection, "@"); got != nil && got.Count() != 0 {
		// The child does not hold the root; only the parent sums it.
		t.Fatalf("child counts the root: %v", got)
	}
	got := parent.summaryOwned(collection, "@")
	if got == nil || got.Count() != len(mine) || got.Metric(1) != float64(2*len(mine)) {
		t.Fatalf("parent root after the bulk: %v, want %d records", got, len(mine))
	}
	boundaries := map[string]bool{}
	for _, r := range mine {
		boundaries[r.Location[:1]] = true
	}
	if contributions != len(boundaries) || pushes == 0 || pushes > 1+contributions/8192 {
		t.Fatalf("%d pushes carried %d contributions for %d boundaries", pushes, contributions, len(boundaries))
	}
	if result, err := child.IngestBulk(ctx, again, false); err != nil || !result.Already {
		t.Fatalf("same batch again: %+v %v", result, err)
	}
	t.Logf("%d records in %d zones below %d boundaries: %d push(es)", len(mine), result.Zones, len(boundaries), pushes)
}

// A node joins after a bulk: the handoff moves bulk zones like written ones,
// and the root sums the batch exactly once across both nodes.
func TestJoinAfterBulkMovesItsZones(t *testing.T) {
	t.Setenv("INDEXUS_STORAGE_ENGINE", storage.EngineZonelog)
	descriptors := []VNodeDescriptor{{ID: ID{16}}, {ID: ID{144}}}
	for i := range descriptors {
		descriptors[i].Name = EncodeName(descriptors[i].ID)
	}
	f := newReadPhaseFixture(t, descriptors, false, false)
	ctx := context.Background()
	t.Cleanup(func() {
		for _, n := range f.nodes {
			n.mesh.summaryMu.Lock()
			n.meshStopFlushLocked()
			n.mesh.summaryMu.Unlock()
		}
	})
	const collection = "0000000000000001"
	var rows []bulk.Row
	for _, a := range ChildCandidates(BASE64, "@") {
		for _, b := range ChildCandidates(BASE64, a)[:4] {
			rows = append(rows, bulk.Row{Location: b, ID: "r", Metrics: []float64{1, 3}})
		}
	}
	bulk.SortRows(rows)
	dir := t.TempDir()
	w, _ := bulk.Create(dir, collection, "@", 2)
	for _, r := range rows {
		if err := w.Add(r); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := w.Close(); err != nil {
		t.Fatal(err)
	}
	var stream bytes.Buffer
	if err := bulk.Pack(&stream, dir); err != nil {
		t.Fatal(err)
	}
	if _, err := f.nodes[0].IngestBulk(ctx, &stream, false); err != nil {
		t.Fatal(err)
	}
	if err := f.nodes[1].JoinCausalCluster(ctx); err != nil {
		t.Fatal(err)
	}
	if err := f.services[0].Sync(ctx, []string{f.services[1].Self.Host}); err != nil {
		t.Fatal(err)
	}
	held := 0
	for _, n := range f.nodes {
		if err := n.meshRefreshView(); err != nil {
			t.Fatal(err)
		}
		if _, err := n.meshFoldOnAuthorityChangeContext(ctx, true); err != nil {
			t.Fatal(err)
		}
		inventory, err := n.mesh.service.Store.CausalInventoryPrefix(collection, "@")
		if err != nil {
			t.Fatal(err)
		}
		mine := 0
		for _, snap := range inventory {
			mine += len(snap.Records)
		}
		if mine == 0 {
			t.Fatalf("%s holds no record: the join moved nothing", n.Name())
		}
		held += mine
	}
	if held != len(rows) {
		t.Fatalf("the two nodes serve %d records, the batch has %d", held, len(rows))
	}
	for _, n := range f.nodes {
		n.meshFlushPendingEdges()
	}
	root, _ := NewZoneKey(collection, "@")
	owner, _ := f.nodes[0].mesh.currentView().OwnerName(root.ID)
	for _, n := range f.nodes {
		if n.Name() != owner {
			continue
		}
		if err := n.meshPollRemoteHosts(); err != nil {
			t.Fatal(err)
		}
		if got := n.summaryOwned(collection, "@"); got == nil || got.Count() != len(rows) || got.Metric(1) != float64(3*len(rows)) {
			t.Fatalf("root after the join: %v, want %d records", got, len(rows))
		}
	}
}
