package summary

import (
	"context"
	"errors"
	"sort"
	"time"

	"github.com/indexus/go-indexus-core/internal/mesh"
	"github.com/indexus/go-indexus-core/internal/storage"
	"github.com/indexus/go-indexus-core/internal/tree"
	"github.com/indexus/go-indexus-core/internal/wire"
)

// foldMark says which view the summaries were last made ready for. The
// sums themselves are the store's (summary_store.go); in memory there are
// only the contributions of remote children and the boundaries to push.
type foldMark struct {
	digest [32]byte
}

// Owned copies the remote contributions under Tree.Mu, then reads the store
// without it, as the /sets answer does: no disk read nor snapshot close under
// the lock that AcceptBatch and the flushes take.
func (t *Tree) Owned(collection, location string) *wire.Abelian {
	t.Mu.Lock()
	if !t.OwnsHere(collection, location) {
		t.Mu.Unlock()
		return wire.NewAbelian(0, nil)
	}
	incoming := t.snapshotIncomingLocked(collection, location)
	t.Mu.Unlock()
	value, _, err := t.valueWithIncoming(collection, location, nil, incoming)
	if err != nil {
		return wire.NewAbelian(0, nil)
	}
	return value
}
func (t *Tree) refreshZone(collection, location string) {
	t.Mu.Lock()
	defer t.Mu.Unlock()
	t.queueAboveLocked(collection, location)
}

// OnLocalWrite queues the boundary above a record this node committed.
func (t *Tree) OnLocalWrite(record storage.Record, previous *storage.Record) {
	add, remove := recordDelta(record, previous)
	if add == nil && remove == nil {
		return
	}
	if key, ok := t.boundaryOf(record.Collection, record.Location); ok {
		t.markDirty(key)
	}
}

// markDirty notes a boundary written since the last flush, without Mu.
func (t *Tree) markDirty(key tree.Key) {
	t.dirtyMu.Lock()
	first := len(t.dirty) == 0
	if t.dirty == nil {
		t.dirty = map[tree.Key]struct{}{}
	}
	t.dirty[key] = struct{}{}
	t.dirtyMu.Unlock()
	if first {
		time.AfterFunc(summaryRemoteWindow, t.sendEdge)
	}
}

// drainDirtyLocked queues the boundaries written since the last flush.
func (t *Tree) drainDirtyLocked() {
	t.dirtyMu.Lock()
	dirty := t.dirty
	t.dirty = nil
	t.dirtyMu.Unlock()
	for key := range dirty {
		t.queueEdgeLocked(key)
	}
}
func (t *Tree) AcceptWire(in mesh.Contribution) error {
	_, err := t.acceptWireChanged(in)
	return err
}
func (t *Tree) acceptWireChanged(in mesh.Contribution) (bool, error) {
	changed, parent, err := t.acceptChild(in)
	if err == nil && changed {
		t.refreshZone(in.Collection, parent)
	}
	return changed, err
}
func (t *Tree) acceptChild(in mesh.Contribution) (bool, string, error) {
	parent := tree.BASE64.Parent(in.Location)
	if in.Collection == "" || parent == "" {
		return false, parent, nil
	}
	if !t.OwnsHere(in.Collection, parent) {
		t.stats.droppedNotOwner.Add(1)
		return false, parent, storage.ErrNotOwner
	}
	if in.Holder.Owner == t.service.Self.Owner {
		// A boundary moved to this node. Canonical local data, not an old wire
		// value, supplies the now-local subtree.
		_, err := t.Fold(context.Background(), true)
		return false, parent, err
	}
	if ok, err := t.checkDescription(in); err != nil || !ok {
		return false, parent, err
	}
	// This check only spares Tree.Mu for messages already stale. The one that
	// decides is repeated under Tree.Mu, which refreshLocked also holds: a
	// contribution is stored only while its holder is current, and evicting it
	// after a later change of holder stays refreshLocked's job.
	if !t.ChildHolderCurrent(in.Collection, in.Location, in.Holder) {
		t.stats.droppedStaleHolder.Add(1)
		return false, parent, nil
	}
	if t.beforeAcceptLock != nil {
		t.beforeAcceptLock(in)
	}
	t.Mu.Lock()
	defer t.Mu.Unlock()
	if !t.ChildHolderCurrent(in.Collection, in.Location, in.Holder) {
		t.stats.droppedStaleHolder.Add(1)
		return false, parent, nil
	}
	if t.olderThanPollLocked(in) {
		t.stats.droppedStaleHolder.Add(1)
		return false, parent, nil
	}
	key := tree.Key{Collection: in.Collection, Location: in.Location}
	value := contributionFromWire(in)
	if old, ok := t.incoming[key]; ok && !newerContribution(old, value) {
		return false, parent, nil
	}
	if t.incoming == nil {
		t.incoming = map[tree.Key]summaryContribution{}
	}
	if _, ok := t.incoming[key]; !ok {
		t.indexIncomingLocked(key, true)
	}
	t.incoming[key] = value
	t.stats.accepted.Add(1)
	return true, parent, nil
}
func (t *Tree) AcceptBatch(contributions []mesh.Contribution) error {
	dirty := map[tree.Key]struct{}{}
	notOwner := false
	for _, in := range contributions {
		changed, parent, err := t.acceptChild(in)
		if errors.Is(err, storage.ErrNotOwner) {
			notOwner = true
			continue
		}
		if err != nil {
			return err
		}
		if changed {
			dirty[tree.Key{Collection: in.Collection, Location: parent}] = struct{}{}
		}
	}
	for key := range dirty {
		t.refreshZone(key.Collection, key.Location)
	}
	if notOwner {
		return storage.ErrNotOwner
	}
	return nil
}
func (t *Tree) Export(collection string, locations []string, parentOwner string) []mesh.Contribution {
	out, _ := t.ExportPage(collection, locations, parentOwner, nil)
	return out
}

// exportKeys is the sorted key list of one paged poll, kept between its pages:
// rebuilding it for every page cost one owner lookup per boundary per page.
type exportKeys struct {
	fold               *foldMark
	collection, parent string
	keys               []tree.Key
}

// ExportPage is Export for one page of a boundary poll: only
// keys after the cursor, at most page.Limit contributions, and whether more
// remain. A single response for all boundaries outgrew the 32 MiB body cap of
// the mesh transport (about 95 000 boundaries) and every poll failed.
func (t *Tree) ExportPage(collection string, locations []string, parentOwner string, page *mesh.SummaryPage) ([]mesh.Contribution, bool) {
	var keys []tree.Key
	var built *foldMark
	if len(locations) == 0 {
		keys, built = t.exportKeysFor(collection, parentOwner, page)
	}
	t.Mu.Lock()
	defer t.Mu.Unlock()
	fold := t.Summaries
	if fold == nil || fold.digest != t.View().Digest || len(locations) == 0 && fold != built {
		return nil, false
	}
	if len(locations) > 0 {
		for _, location := range locations {
			keys = append(keys, tree.Key{Collection: collection, Location: location})
		}
		sort.Slice(keys, func(i, j int) bool { return keys[i].Compare(keys[j]) < 0 })
	}
	from := 0
	if page != nil {
		cursor := tree.Key{Collection: page.Collection, Location: page.Location}
		from = sort.Search(len(keys), func(i int) bool { return cursor.Compare(keys[i]) < 0 })
	}
	var out []mesh.Contribution
	for i := from; i < len(keys); i++ {
		key := keys[i]
		if page != nil && page.Limit > 0 && len(out) == page.Limit {
			return out, true
		}
		if !t.OwnsHere(key.Collection, key.Location) {
			continue
		}
		if wire, err := t.wireLocked(key); err == nil && (wire.Count > 0 || wire.Incomplete || len(locations) > 0) {
			out = append(out, wire)
		}
	}
	if page != nil {
		t.exportKeys = nil // the poll has read its last page
	}
	return out, false
}

// exportKeysFor returns the sorted boundary list of a paged poll and the fold
// it was built for. A first page (empty cursor) rebuilds it, so zones added
// since the previous poll are in it. The walk reads the store and runs
// without t.Mu: under the lock, with tens of thousands of zones, it held
// metrics and every other poll for seconds and handoffs timed out (REM-87).
func (t *Tree) exportKeysFor(collection, parentOwner string, page *mesh.SummaryPage) ([]tree.Key, *foldMark) {
	t.Mu.Lock()
	fold, cached := t.Summaries, t.exportKeys
	t.Mu.Unlock()
	first := page == nil || page.Collection == "" && page.Location == ""
	if !first && cached != nil && cached.fold == fold && cached.collection == collection && cached.parent == parentOwner {
		return cached.keys, fold
	}
	built := &exportKeys{fold: fold, collection: collection, parent: parentOwner, keys: t.exportKeysOf(collection, parentOwner)}
	if page != nil {
		t.Mu.Lock()
		if t.Summaries == fold {
			t.exportKeys = built
		}
		t.Mu.Unlock()
	}
	return built.keys, fold
}

// exportKeysOf lists, sorted, the boundaries whose parent parentOwner owns
// (every boundary when parentOwner is this node or empty). It needs no lock:
// the view is an atomic snapshot and the store is transactional.
func (t *Tree) exportKeysOf(collection, parentOwner string) []tree.Key {
	var keys []tree.Key
	for _, c := range t.service.Store.Collections() {
		if collection != "" && c != collection {
			continue
		}
		for _, key := range t.boundaries(c, t.View()) {
			if parentOwner != "" && parentOwner != t.name {
				parent, err := tree.NewZoneKey(key.Collection, tree.BASE64.Parent(key.Location))
				if err != nil {
					continue
				}
				if owner, _ := t.View().OwnerName(parent.ID); owner != parentOwner {
					continue
				}
			}
			keys = append(keys, key)
		}
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i].Compare(keys[j]) < 0 })
	return keys
}

func (t *Tree) repush(current *tree.View) {
	if current == nil {
		return
	}
	t.Mu.Lock()
	defer t.Mu.Unlock()
	t.Summaries = &foldMark{digest: current.Digest}
	t.refreshLocked(current)
}

func (t *Tree) FoldLocal(ctx context.Context, view *tree.View) (bool, error) {
	// The store keeps the sums: nothing to read, every boundary to push.
	if err := ctx.Err(); err != nil {
		return false, err
	}
	t.Mu.Lock()
	defer t.Mu.Unlock()
	if t.View().Digest != view.Digest {
		return false, nil
	}
	t.Summaries = &foldMark{digest: view.Digest}
	t.revision++
	t.refreshLocked(view)
	return true, nil
}

// SetBeforeAcceptLockForTest runs f between the unlocked holder check of a
// contribution and Tree.Mu, so a test can move the holder in that window.
// Set it before contributions arrive; nil removes it.
func (t *Tree) SetBeforeAcceptLockForTest(f func(mesh.Contribution)) { t.beforeAcceptLock = f }

// SetBetweenLocalReadsForTest runs f in a zone's total between reading its
// local rows and reading the rows below its remote children, so a test can
// commit to the store in that window. nil removes it.
func (t *Tree) SetBetweenLocalReadsForTest(f func()) { t.betweenLocalReads = f }
