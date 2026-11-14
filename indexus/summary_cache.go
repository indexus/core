package indexus

import (
	"context"
	"errors"
	"github.com/indexus/go-indexus-core/internal/mesh"
	"github.com/indexus/go-indexus-core/internal/storage"
	"github.com/indexus/go-indexus-core/internal/tree"
	"sort"
	"time"
)

func (n *Node) summaryTreeLocked() *summaryTree {
	if n.mesh.summaries == nil {
		n.mesh.summaries = newSummaryTree(n.mesh.currentView(), n.Name())
	}
	return n.mesh.summaries
}
func (n *Node) OwnedZoneRows() map[Key]int {
	if n.mesh == nil {
		return nil
	}
	n.mesh.summaryMu.Lock()
	defer n.mesh.summaryMu.Unlock()
	out := map[Key]int{}
	n.mesh.summaries.walk(func(c string, z *summaryZone) {
		if z.source && z.owned && z.direct != nil && z.direct.Count() > 0 {
			out[Key{Collection: c, Location: summaryLocation(z.prefix)}] = z.direct.Count()
		}
	})
	return out
}
func (n *Node) meshSetFromSummary(collection, location string) (*Set, bool) {
	if n.storeSums() {
		return n.storeSet(collection, location)
	}
	n.mesh.summaryMu.Lock()
	defer n.mesh.summaryMu.Unlock()
	tree := n.mesh.summaries
	view := n.mesh.currentView()
	if tree == nil || view == nil || tree.digest != view.Digest || n.mesh.lastFold.IsZero() {
		return nil, false
	}
	z := tree.lookup(collection, location)
	if z == nil {
		return nil, false
	}
	path := summaryPath(location)
	if z.prefix == path && z.source && z.direct != nil && z.direct.Count() > 0 {
		return nil, false
	}
	// The keys of a zone (query.md): each child's one location when it has
	// one, as the scan of the records names it.
	set := NewSet()
	if len(z.prefix) > len(path) {
		if z.total != nil && z.total.Count() > 0 {
			set.Put(groupKey(path, z.prefix[:len(path)+1], z.exactLocation()), z.total.Clone())
		}
		return set, true
	}
	for _, child := range z.children {
		if child.total != nil && child.total.Count() > 0 {
			set.Put(groupKey(path, child.prefix[:len(path)+1], child.exactLocation()), child.total.Clone())
		}
	}
	return set, true
}
func (n *Node) summaryOwned(collection, location string) *Abelian {
	n.mesh.summaryMu.Lock()
	defer n.mesh.summaryMu.Unlock()
	if n.storeSums() {
		if !n.meshOwnsHere(collection, location) {
			return NewAbelian(0, nil)
		}
		value, _, err := n.storeValueLocked(collection, location)
		if err != nil {
			return NewAbelian(0, nil)
		}
		return value
	}
	z := n.mesh.summaries.lookup(collection, location)
	if z == nil || z.total == nil {
		return NewAbelian(0, nil)
	}
	return z.total.Clone()
}
func (n *Node) summaryWireLocked(collection, location string, z *summaryZone) mesh.Contribution {
	revision := max(z.revision, n.mesh.summaries.baseRevision)
	generation := uint64(0)
	if v := n.mesh.currentView(); v != nil {
		generation = v.Generation
	}
	value := z.total
	if value == nil {
		value = emptySummaryValue
	}
	return mesh.Contribution{Collection: collection, Location: location, Epoch: n.mesh.summaryEpoch, Revision: revision, Generation: generation, Holder: n.mesh.service.Self, Count: value.Count(), Metrics: append([]float64(nil), value.Metrics()...), Exact: z.exactLocation()}
}
func (n *Node) queueSummaryLocked(collection string, z *summaryZone) {
	location := summaryLocation(z.prefix)
	if BASE64.Parent(location) == "" {
		return
	}
	if n.mesh.edges == nil {
		n.mesh.edges = map[Key]*summaryEdge{}
	}
	key := Key{Collection: collection, Location: location}
	edge := n.mesh.edges[key]
	if edge == nil {
		edge = &summaryEdge{}
		n.mesh.edges[key] = edge
	}
	wire := n.summaryWireLocked(collection, location, z)
	edge.pending = &wire
	if n.mesh.pendingEdges == nil {
		n.mesh.pendingEdges = map[Key]struct{}{}
	}
	n.mesh.pendingEdges[key] = struct{}{}
	_, wait := coalesceDecision(edge.lastAttempt, time.Now(), summaryRemoteWindow)
	if wait == 0 {
		wait = summaryRemoteWindow
	}
	n.meshArmFlushLocked(time.Now().Add(wait))
}
func (n *Node) refreshSummaryPathLocked(collection string, z *summaryZone) {
	for z != nil && z.owned {
		previous := z.total
		z.recompute()
		if z.revision == 0 || previous == nil || !previous.IsEqual(z.total) {
			n.mesh.summaryRevision++
			z.revision = n.mesh.summaryRevision
		}
		if z.parent != nil && !z.parent.owned {
			n.queueSummaryLocked(collection, z)
			break
		}
		z = z.parent
	}
}
func (n *Node) meshRefreshZone(collection, location string) {
	n.mesh.summaryMu.Lock()
	defer n.mesh.summaryMu.Unlock()
	if n.storeSums() {
		n.storeQueueAboveLocked(collection, location)
		return
	}
	z := n.summaryTreeLocked().ensure(collection, location)
	n.refreshSummaryPathLocked(collection, z)
}

func (n *Node) meshOnLocalWrite(record storage.Record, previous *storage.Record, seq uint64) {
	if n.mesh == nil {
		return
	}
	add, remove := recordDelta(record, previous)
	if add == nil && remove == nil {
		return
	}
	if n.storeSums() {
		n.mesh.summaryMu.Lock()
		n.storeQueueAboveLocked(record.Collection, record.Location)
		n.mesh.summaryMu.Unlock()
		return
	}
	key := Key{Collection: record.Collection, Location: record.Location}
	n.mesh.summaryMu.Lock()
	tree := n.summaryTreeLocked()
	z := tree.exact(key.Collection, key.Location)
	initialize := seq > 1 && (z == nil || !z.source)
	n.mesh.summaryMu.Unlock()
	var canonical *storage.ZoneMetrics
	if initialize {
		zone, err := NewZoneKey(key.Collection, key.Location)
		if err != nil {
			return
		}
		snapshot, err := n.mesh.service.Store.ZoneMetricsContext(context.Background(), zone)
		if err != nil {
			return
		}
		canonical = &snapshot
	}
	n.mesh.summaryMu.Lock()
	defer n.mesh.summaryMu.Unlock()
	tree = n.summaryTreeLocked()
	z = tree.ensure(key.Collection, key.Location)
	if !z.source {
		z.source = true
		tree.sources++
	}
	if canonical != nil {
		z.applyFold(canonical.Seq, metricsTotal(canonical.Records))
	}
	z.applyDelta(seq, add, remove)
	if n.mesh.building != nil {
		n.mesh.building[key] = append(n.mesh.building[key], summaryMutation{seq: seq, add: add, remove: remove})
	}
	n.refreshSummaryPathLocked(key.Collection, z)
}
func metricsTotal(records []storage.RecordMetrics) *Abelian {
	value := NewAbelian(0, nil)
	for _, r := range records {
		if !r.Deleted {
			value.Sum(NewAbelian(itemCount(r.Weight), r.Metrics))
		}
	}
	return value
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
	if !n.storeSums() {
		tree := n.summaryTreeLocked()
		tree.ensure(in.Collection, parent)
		tree.remoteValue(key, value)
	}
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
	tree               *summaryTree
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
	tree := n.mesh.summaries
	if tree == nil || tree.digest != n.mesh.currentView().Digest {
		return nil, false
	}
	var keys []Key
	if len(locations) > 0 {
		for _, location := range locations {
			keys = append(keys, Key{Collection: collection, Location: location})
		}
		sort.Slice(keys, func(i, j int) bool { return keyLess(keys[i], keys[j]) })
	} else if n.storeSums() {
		cached := n.mesh.exportKeys
		first := page == nil || page.Collection == "" && page.Location == ""
		if first || cached == nil || cached.tree != tree || cached.collection != collection || cached.parent != parentOwner {
			cached = &exportKeys{tree: tree, collection: collection, parent: parentOwner, keys: n.storeExportKeysLocked(collection, parentOwner)}
			if page != nil {
				n.mesh.exportKeys = cached
			}
		}
		keys = cached.keys
	} else {
		// A first page (empty cursor) rebuilds the list: zones added since the
		// previous poll are in it.
		cached := n.mesh.exportKeys
		first := page == nil || page.Collection == "" && page.Location == ""
		if first || cached == nil || cached.tree != tree || cached.collection != collection || cached.parent != parentOwner {
			cached = &exportKeys{tree: tree, collection: collection, parent: parentOwner, keys: n.meshExportKeysLocked(tree, collection, parentOwner)}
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
		if n.storeSums() {
			if wire, err := n.storeWireLocked(key); err == nil && (wire.Count > 0 || len(locations) > 0) {
				out = append(out, wire)
			}
			continue
		}
		if z := tree.lookup(key.Collection, key.Location); z != nil {
			out = append(out, n.summaryWireLocked(key.Collection, key.Location, z))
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

// meshExportKeysLocked lists, sorted, the boundaries whose parent parentOwner
// owns, or every owned zone when parentOwner is this node or empty.
func (n *Node) meshExportKeysLocked(tree *summaryTree, collection, parentOwner string) []Key {
	var keys []Key
	if parentOwner != "" && parentOwner != n.Name() {
		for key := range tree.boundaries {
			if collection != "" && key.Collection != collection {
				continue
			}
			parent := BASE64.Parent(key.Location)
			zone, err := NewZoneKey(key.Collection, parent)
			if err != nil {
				continue
			}
			owner, _ := n.mesh.currentView().OwnerName(zone.ID)
			if owner == parentOwner {
				keys = append(keys, key)
			}
		}
	} else {
		tree.walk(func(c string, z *summaryZone) {
			if z.owned && (collection == "" || c == collection) {
				keys = append(keys, Key{Collection: c, Location: summaryLocation(z.prefix)})
			}
		})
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
	if n.storeSums() {
		n.mesh.summaries = newSummaryTree(current, n.Name())
		n.storeRefreshLocked(current)
		return
	}
	old := n.mesh.summaries
	if old == nil {
		return
	}
	tree := newSummaryTree(current, n.Name())
	old.walk(func(c string, z *summaryZone) {
		if z.source && tree.own(c, z.prefix) {
			fresh := tree.setDirect(c, summaryLocation(z.prefix), z.direct, max(z.folded, z.applied))
			fresh.applied = z.applied
		}
	})
	for key, value := range n.mesh.incoming {
		if tree.own(key.Collection, summaryPath(BASE64.Parent(key.Location))) && n.meshChildHolderCurrent(key.Collection, key.Location, value.holder) {
			tree.ensure(key.Collection, BASE64.Parent(key.Location))
			tree.remoteValue(key, value)
		} else {
			delete(n.mesh.incoming, key)
		}
	}
	tree.recompute()
	n.mesh.summaryRevision++
	tree.baseRevision = n.mesh.summaryRevision
	n.mesh.summaries = tree
	n.pruneSummaryEdgesLocked(tree)
	for key, z := range tree.boundaries {
		changed := previous == nil
		if previous != nil {
			parent, _ := NewZoneKey(key.Collection, BASE64.Parent(key.Location))
			before, _ := previous.OwnerName(parent.ID)
			after, _ := current.OwnerName(parent.ID)
			changed = before != after
		}
		if changed {
			n.queueSummaryLocked(key.Collection, z)
		}
	}
}

func (n *Node) meshFoldLocalInventoryContext(ctx context.Context, view *tree.View) (bool, error) {
	if n.storeSums() {
		// The store keeps the sums: nothing to read, every boundary to push.
		if err := ctx.Err(); err != nil {
			return false, err
		}
		n.mesh.summaryMu.Lock()
		defer n.mesh.summaryMu.Unlock()
		if n.mesh.currentView().Digest != view.Digest {
			return false, nil
		}
		n.mesh.summaries = newSummaryTree(view, n.Name())
		n.mesh.summaryRevision++
		n.storeRefreshLocked(view)
		return true, nil
	}
	tree := newSummaryTree(view, n.Name())
	n.mesh.summaryMu.Lock()
	n.mesh.building = map[Key][]summaryMutation{}
	n.mesh.summaryMu.Unlock()
	published := false
	defer func() {
		if !published {
			n.mesh.summaryMu.Lock()
			n.mesh.building = nil
			n.mesh.summaryMu.Unlock()
		}
	}()
	err := n.mesh.service.Store.WalkInventoryMetricsContext(ctx, func(zone storage.ZoneMetrics) error {
		owner, _ := view.OwnerName(zone.Zone.ID)
		if owner != n.Name() {
			return nil
		}
		tree.setDirect(zone.Zone.Collection, zone.Zone.Location, metricsTotal(zone.Records), zone.Seq)
		return ctx.Err()
	})
	if err != nil {
		return false, err
	}
	if err = ctx.Err(); err != nil {
		return false, err
	}
	// Recompute off the read lock. Publication merges writes committed during
	// the snapshot, replaying only deltas newer than its per-zone sequence.
	tree.recompute()
	n.mesh.summaryMu.Lock()
	defer n.mesh.summaryMu.Unlock()
	if n.mesh.currentView().Digest != view.Digest {
		return false, nil
	}
	for key, events := range n.mesh.building {
		z := tree.ensure(key.Collection, key.Location)
		if !z.source {
			z.source = true
			tree.sources++
		}
		for _, event := range events {
			z.applyDelta(event.seq, event.add, event.remove)
		}
	}
	for key, value := range n.mesh.incoming {
		parent := BASE64.Parent(key.Location)
		if !n.meshOwnsHere(key.Collection, parent) || !n.meshChildHolderCurrent(key.Collection, key.Location, value.holder) {
			delete(n.mesh.incoming, key)
			continue
		}
		tree.ensure(key.Collection, parent)
		tree.remoteValue(key, value)
	}
	if len(n.mesh.building) > 0 || len(n.mesh.incoming) > 0 {
		tree.recompute()
	}
	n.mesh.summaryRevision++
	tree.baseRevision = n.mesh.summaryRevision
	n.mesh.summaries = tree
	n.pruneSummaryEdgesLocked(tree)
	n.mesh.building = nil
	published = true
	for key, z := range tree.boundaries {
		n.queueSummaryLocked(key.Collection, z)
	}
	return true, nil
}

// Retain transport state only for current outbound ownership boundaries.
func (n *Node) pruneSummaryEdgesLocked(tree *summaryTree) {
	for key := range n.mesh.edges {
		if _, exists := tree.boundaries[key]; !exists {
			delete(n.mesh.edges, key)
			delete(n.mesh.pendingEdges, key)
		}
	}
}
