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
	digest     [32]byte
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
	// Only inventory readers wait here. Local writes and summary acceptance do
	// not take this mutex; concurrent polls coalesce into one discovery.
	t.exportMu.Lock()
	defer t.exportMu.Unlock()
	view := t.View()
	inventory, err := t.service.Store.ZoneInventory(context.Background())
	if err != nil {
		return nil, nil
	}
	cached := t.exportKeys
	if cached != nil && cached.digest == view.Digest && cached.revision == inventory.Revision() && (cached.collection == "" || cached.collection == collection) {
		return cached.keys, fold
	}
	keys := t.boundariesAt(collection, view, inventory)
	sort.Slice(keys, func(i, j int) bool { return keys[i].Compare(keys[j]) < 0 })
	// Conservatively include spare slice capacity and the referenced strings.
	// Oversized inventories still stream by cursor but are not retained.
	bytes := cap(keys) * 64
	for _, key := range keys {
		bytes += len(key.Collection) + len(key.Location)
	}
	t.exportKeys = nil
	if bytes <= t.ExportCacheBytes && t.ExportCacheBytes > 0 {
		t.exportKeys = &exportKeys{digest: view.Digest, revision: inventory.Revision(), collection: collection, keys: keys}
	}
	return keys, fold
}
