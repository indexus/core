package indexus

import (
	"context"
	"errors"
	"sort"

	"github.com/indexus/go-indexus-core/internal/mesh"
	"github.com/indexus/go-indexus-core/internal/storage"
	"github.com/indexus/go-indexus-core/internal/tree"
	"github.com/indexus/go-indexus-core/internal/wire"
)

// summaryFold says which view the summaries were last made ready for. The
// sums themselves are the store's (summary_store.go); in memory there are
// only the contributions of remote children and the boundaries to push.
type summaryFold struct {
	digest [32]byte
}

func (n *Node) meshSetFromSummary(collection, location string) (*Set, bool) {
	return n.storeSet(collection, location)
}
func (n *Node) summaryOwned(collection, location string) *Abelian {
	n.mesh.summaryMu.Lock()
	defer n.mesh.summaryMu.Unlock()
	if !n.meshOwnsHere(collection, location) {
		return wire.NewAbelian(0, nil)
	}
	value, _, err := n.storeValueLocked(collection, location)
	if err != nil {
		return wire.NewAbelian(0, nil)
	}
	return value
}
func (n *Node) meshRefreshZone(collection, location string) {
	n.mesh.summaryMu.Lock()
	defer n.mesh.summaryMu.Unlock()
	n.storeQueueAboveLocked(collection, location)
}

func (n *Node) meshOnLocalWrite(record storage.Record, previous *storage.Record, seq uint64) {
	if n.mesh == nil {
		return
	}
	add, remove := recordDelta(record, previous)
	if add == nil && remove == nil {
		return
	}
	n.mesh.summaryMu.Lock()
	n.storeQueueAboveLocked(record.Collection, record.Location)
	n.mesh.summaryMu.Unlock()
}
func (n *Node) meshAcceptWire(in mesh.Contribution) error {
	_, err := n.meshAcceptWireChanged(in)
	return err
}
func (n *Node) meshAcceptWireChanged(in mesh.Contribution) (bool, error) {
	changed, parent, err := n.meshAcceptChild(in)
	if err == nil && changed {
		n.meshRefreshZone(in.Collection, parent)
	}
	return changed, err
}
func (n *Node) meshAcceptChild(in mesh.Contribution) (bool, string, error) {
	parent := BASE64.Parent(in.Location)
	if in.Collection == "" || parent == "" {
		return false, parent, nil
	}
	if !n.meshOwnsHere(in.Collection, parent) {
		n.mesh.stats.droppedNotOwner.Add(1)
		return false, parent, storage.ErrNotOwner
	}
	if in.Holder == n.mesh.service.Self {
		// A boundary moved to this node. Canonical local data, not an old wire
		// value, supplies the now-local subtree.
		_, err := n.meshFoldOnAuthorityChange(true)
		return false, parent, err
	}
	n.mesh.summaryMu.Lock()
	defer n.mesh.summaryMu.Unlock()
	if !n.meshChildHolderCurrent(in.Collection, in.Location, in.Holder) {
		n.mesh.stats.droppedStaleHolder.Add(1)
		return false, parent, nil
	}
	key := Key{Collection: in.Collection, Location: in.Location}
	value := contributionFromWire(in)
	if old, ok := n.mesh.incoming[key]; ok && !newerContribution(old, value) {
		return false, parent, nil
	}
	if n.mesh.incoming == nil {
		n.mesh.incoming = map[Key]summaryContribution{}
	}
	n.mesh.incoming[key] = value
	n.mesh.stats.accepted.Add(1)
	return true, parent, nil
}
func (n *Node) meshAcceptContributionBatch(contributions []mesh.Contribution) error {
	dirty := map[Key]struct{}{}
	notOwner := false
	for _, in := range contributions {
		changed, parent, err := n.meshAcceptChild(in)
		if errors.Is(err, storage.ErrNotOwner) {
			notOwner = true
			continue
		}
		if err != nil {
			return err
		}
		if changed {
			dirty[Key{Collection: in.Collection, Location: parent}] = struct{}{}
		}
	}
	for key := range dirty {
		n.meshRefreshZone(key.Collection, key.Location)
	}
	if notOwner {
		return storage.ErrNotOwner
	}
	return nil
}
func (n *Node) meshExportWire(collection string, locations []string, parentOwner string) []mesh.Contribution {
	out, _ := n.meshExportWirePage(collection, locations, parentOwner, nil)
	return out
}

func keyLess(a, b Key) bool {
	if a.Collection != b.Collection {
		return a.Collection < b.Collection
	}
	return a.Location < b.Location
}

// exportKeys is the sorted key list of one paged poll, kept between its pages:
// rebuilding it for every page cost one owner lookup per boundary per page.
type exportKeys struct {
	fold               *summaryFold
	collection, parent string
	keys               []Key
}

// meshExportWirePage is meshExportWire for one page of a boundary poll: only
// keys after the cursor, at most page.Limit contributions, and whether more
// remain. A single response for all boundaries outgrew the 32 MiB body cap of
// the mesh transport (about 95 000 boundaries) and every poll failed.
func (n *Node) meshExportWirePage(collection string, locations []string, parentOwner string, page *mesh.SummaryPage) ([]mesh.Contribution, bool) {
	n.mesh.summaryMu.Lock()
	defer n.mesh.summaryMu.Unlock()
	fold := n.mesh.summaries
	if fold == nil || fold.digest != n.mesh.currentView().Digest {
		return nil, false
	}
	var keys []Key
	if len(locations) > 0 {
		for _, location := range locations {
			keys = append(keys, Key{Collection: collection, Location: location})
		}
		sort.Slice(keys, func(i, j int) bool { return keyLess(keys[i], keys[j]) })
	} else {
		// A first page (empty cursor) rebuilds the list: zones added since the
		// previous poll are in it.
		cached := n.mesh.exportKeys
		first := page == nil || page.Collection == "" && page.Location == ""
		if first || cached == nil || cached.fold != fold || cached.collection != collection || cached.parent != parentOwner {
			cached = &exportKeys{fold: fold, collection: collection, parent: parentOwner, keys: n.storeExportKeysLocked(collection, parentOwner)}
			if page != nil {
				n.mesh.exportKeys = cached
			}
		}
		keys = cached.keys
	}
	from := 0
	if page != nil {
		cursor := Key{Collection: page.Collection, Location: page.Location}
		from = sort.Search(len(keys), func(i int) bool { return keyLess(cursor, keys[i]) })
	}
	var out []mesh.Contribution
	for i := from; i < len(keys); i++ {
		key := keys[i]
		if page != nil && page.Limit > 0 && len(out) == page.Limit {
			return out, true
		}
		if !n.meshOwnsHere(key.Collection, key.Location) {
			continue
		}
		if wire, err := n.storeWireLocked(key); err == nil && (wire.Count > 0 || len(locations) > 0) {
			out = append(out, wire)
		}
	}
	if page != nil {
		n.mesh.exportKeys = nil // the poll has read its last page
	}
	return out, false
}

// storeExportKeysLocked lists, sorted, the boundaries whose parent
// parentOwner owns (every boundary when parentOwner is this node or empty).
func (n *Node) storeExportKeysLocked(collection, parentOwner string) []Key {
	var keys []Key
	for _, c := range n.mesh.service.Store.Collections() {
		if collection != "" && c != collection {
			continue
		}
		for _, key := range n.storeBoundaries(c, n.mesh.currentView()) {
			if parentOwner != "" && parentOwner != n.Name() {
				parent, err := NewZoneKey(key.Collection, BASE64.Parent(key.Location))
				if err != nil {
					continue
				}
				if owner, _ := n.mesh.currentView().OwnerName(parent.ID); owner != parentOwner {
					continue
				}
			}
			keys = append(keys, key)
		}
	}
	sort.Slice(keys, func(i, j int) bool { return keyLess(keys[i], keys[j]) })
	return keys
}

func (n *Node) meshRepushBoundaries(previous, current *tree.View) {
	if n.mesh == nil || current == nil {
		return
	}
	n.mesh.summaryMu.Lock()
	defer n.mesh.summaryMu.Unlock()
	n.mesh.summaries = &summaryFold{digest: current.Digest}
	n.storeRefreshLocked(current)
}

func (n *Node) meshFoldLocalInventoryContext(ctx context.Context, view *tree.View) (bool, error) {
	// The store keeps the sums: nothing to read, every boundary to push.
	if err := ctx.Err(); err != nil {
		return false, err
	}
	n.mesh.summaryMu.Lock()
	defer n.mesh.summaryMu.Unlock()
	if n.mesh.currentView().Digest != view.Digest {
		return false, nil
	}
	n.mesh.summaries = &summaryFold{digest: view.Digest}
	n.mesh.summaryRevision++
	n.storeRefreshLocked(view)
	return true, nil
}
