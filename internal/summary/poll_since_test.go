package summary

import (
	"fmt"
	"testing"

	"github.com/indexus/go-indexus-core/internal/mesh"
	"github.com/indexus/go-indexus-core/internal/storage"
	"github.com/indexus/go-indexus-core/internal/tree"
)

// SUM-POLL-1: a poll since a revision this tree gave carries only the
// boundaries queued after it; anything the tree cannot vouch for is full.
func TestPollSinceCarriesOnlyBoundariesQueuedAfterIt(t *testing.T) {
	tr := inventoryTree(t)
	full, _, delta := tr.ExportPage("", nil, "", &mesh.SummaryPage{})
	if delta || len(full) == 0 {
		t.Fatalf("first poll delta=%v n=%d, want a full answer", delta, len(full))
	}
	status := tr.PollStatus()
	since := func() *mesh.SummaryPage {
		return &mesh.SummaryPage{Since: status.Revision, SinceEpoch: status.Epoch}
	}
	quiet, _, delta := tr.ExportPage("", nil, "", since())
	if !delta || len(quiet) != 0 {
		t.Fatalf("quiet poll delta=%v n=%d, want an empty delta", delta, len(quiet))
	}
	// A write after the status reaches the next delta, drained or not.
	_, err := tr.service.Store.Write("late", storage.Record{Collection: "Demo000000000000", Location: "1000000000000003", ID: "late"})
	if err != nil {
		t.Fatal(err)
	}
	tr.markDirty(tree.Key{Collection: full[0].Collection, Location: full[0].Location})
	changed, _, delta := tr.ExportPage("", nil, "", since())
	if !delta || len(changed) != 1 || changed[0].Count != full[0].Count+1 {
		t.Fatalf("delta=%v changed=%+v, want the one boundary with %d", delta, changed, full[0].Count+1)
	}
	// Each refusal answers in full.
	for name, page := range map[string]*mesh.SummaryPage{
		"no mark":     {},
		"other epoch": {Since: status.Revision, SinceEpoch: status.Epoch + 1},
		"future":      {Since: status.Revision + 1000, SinceEpoch: status.Epoch},
	} {
		out, _, delta := tr.ExportPage("", nil, "", page)
		if delta || len(out) == 0 {
			t.Fatalf("%s: delta=%v n=%d, want full", name, delta, len(out))
		}
	}
	// A refold can drop or move boundaries without queueing them.
	tr.Mu.Lock()
	tr.refreshLocked(tr.View())
	tr.Mu.Unlock()
	if _, _, delta := tr.ExportPage("", nil, "", since()); delta {
		t.Fatal("poll since before a refold answered as a delta")
	}
	if _, _, delta := tr.ExportPage("", nil, "", &mesh.SummaryPage{Since: tr.PollStatus().Revision, SinceEpoch: status.Epoch}); !delta {
		t.Fatal("poll since after the refold was not a delta")
	}
}

// A boundary emptied since the mark travels as zero: a delta has no repair.
func TestPollSinceCarriesEmptiedBoundaries(t *testing.T) {
	tr := inventoryTree(t)
	full, _, _ := tr.ExportPage("", nil, "", nil)
	status := tr.PollStatus()
	for i := range 8 {
		r := storage.Record{Collection: "Demo000000000000", Location: fmt.Sprintf("1%015d", i), ID: fmt.Sprint(i), Deleted: true}
		if _, err := tr.service.Store.Write(fmt.Sprint("delete", i), r); err != nil {
			t.Fatal(err)
		}
		tr.markDirty(tree.Key{Collection: full[0].Collection, Location: full[0].Location})
	}
	out, _, delta := tr.ExportPage("", nil, "", &mesh.SummaryPage{Since: status.Revision, SinceEpoch: status.Epoch})
	if !delta || len(out) != 1 || out[0].Count != 0 {
		t.Fatalf("delta=%v out=%+v, want one zero", delta, out)
	}
}

func TestPollSinceKeepsParentScopeAndCursorOrder(t *testing.T) {
	tr := deepBoundaryTree(t, 12)
	tr.ExportCacheBytes = 512
	const collection = "Many000000000000"
	if full, _, delta := tr.ExportPage(collection, nil, "parent", nil); delta || len(full) != 12 {
		t.Fatalf("full poll delta=%v n=%d", delta, len(full))
	}
	keys, _ := tr.exportKeysFor(collection, false)
	if tr.exportKeys == nil || len(tr.exportKeys.packed) == 0 {
		t.Fatal("fixture must exercise a packed inventory")
	}
	tr.PollStatus()
	tr.markDirty(keys[2])
	tr.Mu.Lock()
	tr.drainDirtyLocked()
	tr.Mu.Unlock()
	status := tr.PollStatus()
	for _, i := range []int{9, 3, 9} {
		tr.markDirty(keys[i])
	}
	page := &mesh.SummaryPage{Since: status.Revision, SinceEpoch: status.Epoch, Limit: 1}
	if out, more, delta := tr.ExportPage(collection, nil, "other", page); !delta || more || len(out) != 0 {
		t.Fatalf("foreign parent delta=%v more=%v out=%v", delta, more, out)
	}
	for _, i := range []int{3, 9} {
		out, more, delta := tr.ExportPage(collection, nil, "parent", page)
		if !delta || more != (i == 3) || len(out) != 1 || out[0].Location != keys[i].Location {
			t.Fatalf("boundary %d: delta=%v more=%v out=%v", i, delta, more, out)
		}
		page.Collection, page.Location = out[0].Collection, out[0].Location
	}
}

// One whole poll of 16 384 boundaries, in pages of 8 192, full or since a
// mark with 1 % of the boundaries written after it.
func BenchmarkPollSince(b *testing.B) {
	const n = 16384
	tr := deepBoundaryTree(b, n)
	const collection = "Many000000000000"
	keys, _ := tr.exportKeysFor(collection, false)
	poll := func(since *mesh.SummaryStatus) int {
		total := 0
		page := &mesh.SummaryPage{Limit: 8192}
		if since != nil {
			page.Since, page.SinceEpoch = since.Revision, since.Epoch
		}
		for {
			out, more, _ := tr.ExportPage("", nil, "parent", page)
			total += len(out)
			if !more {
				return total
			}
			last := out[len(out)-1]
			page.Collection, page.Location = last.Collection, last.Location
		}
	}
	b.Run("full", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if got := poll(nil); got != n {
				b.Fatalf("full poll %d, want %d", got, n)
			}
		}
	})
	b.Run("since-1pct", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			b.StopTimer()
			status := tr.PollStatus()
			for i := 0; i < n; i += 100 {
				tr.markDirty(keys[i])
			}
			b.StartTimer()
			if got := poll(status); got != (n+99)/100 {
				b.Fatalf("delta poll %d, want %d", got, (n+99)/100)
			}
		}
	})
}
