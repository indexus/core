package summary

import (
	"context"
	"github.com/indexus/go-indexus-core/internal/storage"
	"slices"
	"sort"

	"github.com/indexus/go-indexus-core/internal/tree"
)

// One immutable boundary inventory is shared by all parent polls. The key
// depends on topology and the spatial catalog, never metadata-only commits.
// Contributions are always read anew and rechecked for local authority.
type exportKeys struct {
	cell       tree.Region
	revision   uint64
	collection string
	keys       []tree.Key
	inventory  storage.ZoneInventory
}

// A page after the first continues a poll: it reads the inventory its poll
// started on, when that one is still held.
func (t *Tree) exportKeysFor(collection string, continuing bool) ([]tree.Key, *foldMark) {
	t.Mu.Lock()
	fold := t.Summaries
	t.Mu.Unlock()
	if fold == nil {
		return nil, nil
	}
	keys, err := t.boundaryKeys(collection, t.View(), continuing)
	if err != nil {
		return nil, nil
	}
	return keys, fold
}

// Ownership transitions depend on this vnode's cell, not on every remote
// membership change. Parent destinations are filtered against the current view.
func (t *Tree) boundaryKeys(collection string, view *tree.View, continuing bool) ([]tree.Key, error) {
	cell, err := tree.Cell(view, t.name)
	if err != nil {
		return nil, err
	}
	// Only inventory readers wait here. Local writes and summary acceptance do
	// not take this mutex; concurrent polls coalesce into one discovery.
	t.exportMu.Lock()
	defer t.exportMu.Unlock()
	cached := t.exportKeys
	fits := cached != nil && cached.cell == cell && (cached.collection == "" || cached.collection == collection)
	if fits && continuing {
		// A node that creates zones changes its revision at every write:
		// each page of a poll then rebuilt the whole inventory (AWS
		// 2026-11-26: 38 % of a donor's CPU in boundaryKeys). The cursor of
		// a poll walks the list its first page built; a boundary created
		// since is in the next poll's.
		t.stats.exportKeysContinued.Add(1)
		return cached.keys, nil
	}
	inventory, err := t.service.Store.ZoneInventory(context.Background())
	if err != nil {
		return nil, err
	}
	if fits && cached.revision == inventory.Revision() {
		t.stats.exportKeysReused.Add(1)
		return cached.keys, nil
	}
	if fits {
		if keys, ok := t.extendExportKeys(cached, inventory); ok {
			return keys, nil
		}
	}
	t.stats.exportKeysBuilt.Add(1)
	keys := boundariesIn(collection, cell, inventory)
	sort.Slice(keys, func(i, j int) bool { return keys[i].Compare(keys[j]) < 0 })
	t.exportKeys = &exportKeys{cell: cell, revision: inventory.Revision(), collection: collection, keys: keys, inventory: inventory}
	t.boundExportKeys()
	return keys, nil
}

// extendExportKeys brings cached to inventory when zones were only added:
// the boundaries of the new zones join the list, at the cost of those zones.
// A node under load creates zones at every write, and each first page of a
// poll rebuilt the boundaries of all of them (AWS 2026-11-26: 38 % of a
// donor's CPU). Neither the list nor its record is changed in place: polls read them unlocked.
func (t *Tree) extendExportKeys(cached *exportKeys, inventory storage.ZoneInventory) ([]tree.Key, bool) {
	walk := newBoundaryWalk(cached.collection, cached.cell)
	var found []tree.Key
	if !inventory.Since(cached.inventory, func(z tree.ZoneKey) { found = walk.add(found, z) }) {
		return nil, false
	}
	keys := cached.keys
	for _, key := range found {
		at, held := slices.BinarySearchFunc(keys, key, tree.Key.Compare)
		if !held {
			keys = slices.Insert(slices.Clone(keys), at, key)
		}
	}
	t.exportKeys = &exportKeys{cell: cached.cell, revision: inventory.Revision(), collection: cached.collection, keys: keys, inventory: inventory}
	t.stats.exportKeysExtended.Add(1)
	t.boundExportKeys()
	return keys, true
}

// boundExportKeys drops an inventory larger than ExportCacheBytes: it still
// answers the poll that built it, and the next one builds it again.
func (t *Tree) boundExportKeys() {
	keys := t.exportKeys.keys
	// Conservatively include spare slice capacity and the referenced strings.
	bytes := 128 + cap(keys)*64
	for _, key := range keys {
		bytes += len(key.Collection) + len(key.Location)
	}
	if bytes <= t.ExportCacheBytes {
		return
	}
	t.stats.exportKeysOversized.Add(1)
	t.exportKeys = nil
}
