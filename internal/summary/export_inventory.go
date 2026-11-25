package summary

import (
	"sort"

	"github.com/indexus/go-indexus-core/internal/mesh"
	"github.com/indexus/go-indexus-core/internal/tree"
)

// One immutable boundary inventory is shared by all parent polls. The first
// page checks storage revision; subsequent pages may continue the same list.
// Contributions are always read anew and rechecked for local authority.
type exportKeys struct {
	fold       *foldMark
	revision   uint64
	collection string
	keys       []tree.Key
}

func (t *Tree) exportKeysFor(collection string, page *mesh.SummaryPage) ([]tree.Key, *foldMark) {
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
	first := page == nil || page.Collection == "" && page.Location == ""
	cached := t.exportKeys
	if cached != nil && cached.fold == fold && (cached.collection == "" || cached.collection == collection) {
		if !first {
			return cached.keys, fold
		}
		revision, err := t.service.Store.Revision()
		if err != nil {
			return nil, nil
		}
		if revision == cached.revision {
			return cached.keys, fold
		}
	}
	version := t.service.Store.OpenZoneSums()
	defer version.Close()
	view := t.View()
	var keys []tree.Key
	for _, name := range version.Collections() {
		if collection != "" && collection != name {
			continue
		}
		found, err := t.boundariesAt(name, view, version)
		if err != nil {
			return nil, nil
		} // never cache a partial inventory after I/O failure
		keys = append(keys, found...)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i].Compare(keys[j]) < 0 })
	// Conservatively include spare slice capacity and the referenced strings.
	// Oversized inventories still stream by cursor but are not retained.
	bytes := cap(keys) * 64
	for _, key := range keys {
		bytes += len(key.Collection) + len(key.Location)
	}
	t.exportKeys = nil
	if bytes <= t.ExportCacheBytes && t.ExportCacheBytes > 0 {
		t.exportKeys = &exportKeys{fold: fold, revision: version.Revision(), collection: collection, keys: keys}
	}
	return keys, fold
}
