package indexus

// readProjection builds the historical Set shape from live inventory rows.
// It is private to a single read: no authority, persistence or writer state.
type readProjection struct {
	base   Encoder
	sets   map[string]*Set
	leaves map[string]string
}

func newReadProjection(root string, base Encoder) *readProjection {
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
