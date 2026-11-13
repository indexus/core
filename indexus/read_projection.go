package indexus

import (
	"context"
	"sort"
	"strings"

	"github.com/indexus/go-indexus-core/internal/tree"
)

// readProjection builds the drill-down Set response from live inventory rows.
// It is private to a single read: no authority, persistence or writer state.
type readProjection struct {
	base   tree.Encoder
	sets   map[string]*Set
	leaves map[string]string
}

func newReadProjection(root string, base tree.Encoder) *readProjection {
	return &readProjection{base: base, sets: map[string]*Set{root: NewSet()}, leaves: map[string]string{}}
}

func (p *readProjection) add(location, id string, metrics []float64) {
	entry := location + ":" + id
	value := NewAbelian(1, metrics)
	if key, indexed := p.leaves[entry]; indexed {
		if set := p.sets[key]; set != nil {
			if previous, ok := set.Get(entry); ok && previous.Count() == 1 {
				if previous.IsEqual(value) {
					return
				}
				set.Put(entry, value)
				child, parent := key, p.base.Parent(key)
				for parent != "" {
					ancestor := p.sets[parent]
					if ancestor == nil {
						return
					}
					if set := p.sets[child]; set != nil {
						ancestor.Put(child, set.Abelian())
					}
					child, parent = parent, p.base.Parent(parent)
				}
				return
			}
		}
		delete(p.leaves, entry)
	}

	added := false
	child, parent := "", location
	for parent != "" {
		child, parent = parent, p.base.Parent(parent)
		set := p.sets[parent]
		if set == nil {
			continue
		}
		if !added {
			set.addAndSplit(entry, value, p.base, p.sets, parent, p.base.Length(), p.leaves)
			if _, ok := p.leaves[entry]; !ok {
				p.leaves[entry] = parent
			}
		} else {
			set.Incr(child, value)
		}
		added = true
	}
	if !added {
		if set := p.sets[location]; set != nil {
			set.Put(entry, value)
			p.leaves[entry] = location
		}
	}
}

// result preserves the drill-down shape. A non-materialized prefix needs a
// flat fallback, built only on demand from the existing leaf index.
func (p *readProjection) result(prefix string) *Set {
	result, _ := p.resultContext(context.Background(), prefix)
	return result
}

func (p *readProjection) resultContext(ctx context.Context, prefix string) (*Set, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if set := p.sets[prefix]; set != nil {
		return set, nil
	}
	keys := make([]string, 0, len(p.leaves))
	for entry := range p.leaves {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		location, _, _ := strings.Cut(entry, ":")
		if prefix == p.base.Root() || strings.HasPrefix(location, prefix) {
			keys = append(keys, entry)
		}
	}
	// Match durable inventory's (location, record ID) order, including paths
	// containing '-' or digits. Sorting the joined string would change rounding.
	sort.Slice(keys, func(i, j int) bool {
		a, ai, _ := strings.Cut(keys[i], ":")
		b, bi, _ := strings.Cut(keys[j], ":")
		if a != b {
			return a < b
		}
		return ai < bi
	})
	result := NewSet()
	for _, entry := range keys {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if value, ok := p.sets[p.leaves[entry]].Get(entry); ok {
			result.Put(entry, value.Clone())
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return result, nil
}
