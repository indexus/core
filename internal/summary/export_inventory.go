package summary

import (
	"context"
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
}

func (t *Tree) exportKeysFor(collection string) ([]tree.Key, *foldMark) {
	t.Mu.Lock()
	fold := t.Summaries
	t.Mu.Unlock()
	if fold == nil {
		return nil, nil
	}
	keys, err := t.boundaryKeys(collection, t.View())
	if err != nil {
		return nil, nil
	}
	return keys, fold
}

// Ownership transitions depend on this vnode's cell, not on every remote
// membership change. Parent destinations are filtered against the current view.
func (t *Tree) boundaryKeys(collection string, view *tree.View) ([]tree.Key, error) {
	cell, err := tree.Cell(view, t.name)
	if err != nil {
		return nil, err
	}
	// Only inventory readers wait here. Local writes and summary acceptance do
	// not take this mutex; concurrent polls coalesce into one discovery.
	t.exportMu.Lock()
	defer t.exportMu.Unlock()
	inventory, err := t.service.Store.ZoneInventory(context.Background())
	if err != nil {
		return nil, err
	}
	cached := t.exportKeys
	if cached != nil && cached.cell == cell && cached.revision == inventory.Revision() && (cached.collection == "" || cached.collection == collection) {
		return cached.keys, nil
	}
	keys := boundariesIn(collection, cell, inventory)
	sort.Slice(keys, func(i, j int) bool { return keys[i].Compare(keys[j]) < 0 })
	// Conservatively include spare slice capacity and the referenced strings.
	// Oversized inventories still stream by cursor but are not retained.
	bytes := 128 + cap(keys)*64
	for _, key := range keys {
		bytes += len(key.Collection) + len(key.Location)
	}
	t.exportKeys = nil
	if bytes <= t.ExportCacheBytes && t.ExportCacheBytes > 0 {
		t.exportKeys = &exportKeys{cell: cell, revision: inventory.Revision(), collection: collection, keys: keys}
	}
	return keys, nil
}
