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
