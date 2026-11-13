package indexus

import (
	"sort"
	"strings"

	"github.com/indexus/go-indexus-core/internal/tree"
)

// A summary exists only at a source, a branch or an ownership boundary.
// All other zoom levels are positions along compressed edges.
type summaryZone struct {
	prefix                    string
	parent                    *summaryZone
	children                  []*summaryZone
	direct, total             *Abelian
	remote                    *summaryContribution
	folded, applied, revision uint64
	source, owned             bool
}
type summaryTree struct {
	roots          map[string]*summaryZone
	boundaries     map[Key]*summaryZone
	own            func(string, string) bool
	single         bool
	digest         [32]byte
	nodes, sources int
	baseRevision   uint64
}
type summaryMutation struct {
	seq         uint64
	add, remove *Abelian
}

func newSummaryTree(view *tree.View, self string) *summaryTree {
	t := &summaryTree{roots: map[string]*summaryZone{}, boundaries: map[Key]*summaryZone{}, single: view.Len() == 1, digest: view.Digest}
	if t.single {
		active := view.HasName(self)
		t.own = func(string, string) bool { return active }
		return t
	}
	t.own = func(collection, prefix string) bool {
		z, e := NewZoneKey(collection, summaryLocation(prefix))
		if e != nil {
			return false
		}
		owner, _ := view.OwnerName(z.ID)
		return owner == self
	}
	return t
}
func summaryPath(location string) string {
	if location == BASE64.Root() {
		return ""
	}
	return location
}
func summaryLocation(prefix string) string {
	if prefix == "" {
		return BASE64.Root()
	}
	return prefix
}
func (t *summaryTree) makeNode(collection, prefix string) *summaryZone {
	t.nodes++
	return &summaryZone{prefix: prefix, owned: t.own(collection, prefix), total: emptySummaryValue}
}
func commonPrefix(a, b string) int {
	i := 0
	for i < len(a) && i < len(b) && a[i] == b[i] {
		i++
	}
	return i
}
func childIndex(n *summaryZone, c byte) int {
	return sort.Search(len(n.children), func(i int) bool { return n.children[i].prefix[len(n.prefix)] >= c })
}
func (t *summaryTree) insert(collection, path string) *summaryZone {
	root := t.roots[collection]
	if root == nil {
		root = t.makeNode(collection, "")
		t.roots[collection] = root
	}
	n := root
	for len(path) > len(n.prefix) {
		i := childIndex(n, path[len(n.prefix)])
		if i == len(n.children) || n.children[i].prefix[len(n.prefix)] != path[len(n.prefix)] {
			child := t.makeNode(collection, path)
			child.parent = n
			n.children = append(n.children, nil)
			copy(n.children[i+1:], n.children[i:])
			n.children[i] = child
			return child
		}
		child := n.children[i]
		shared := commonPrefix(path, child.prefix)
		if shared == len(child.prefix) {
			n = child
			continue
		}
		branch := t.makeNode(collection, path[:shared])
		branch.parent = n
		child.parent = branch
		branch.children = []*summaryZone{child}
		n.children[i] = branch
		if shared == len(path) {
			return branch
		}
		fresh := t.makeNode(collection, path)
		fresh.parent = branch
		if fresh.prefix[shared] < child.prefix[shared] {
			branch.children = []*summaryZone{fresh, child}
		} else {
			branch.children = append(branch.children, fresh)
		}
		return fresh
	}
	return n
}
func (t *summaryTree) ensure(collection, location string) *summaryZone {
	path := summaryPath(location)
	if !t.single {
		previous := t.own(collection, "")
		for i := 1; i <= len(path); i++ {
			current := t.own(collection, path[:i])
			if current != previous {
				t.insert(collection, path[:i-1])
				boundary := t.insert(collection, path[:i])
				if current {
					t.boundaries[Key{Collection: collection, Location: summaryLocation(boundary.prefix)}] = boundary
				}
			}
			previous = current
		}
	}
	return t.insert(collection, path)
}

// lookup also resolves a virtual prefix inside a compressed edge.
func (t *summaryTree) lookup(collection, location string) *summaryZone {
	if t == nil {
		return nil
	}
	path := summaryPath(location)
	n := t.roots[collection]
	if n == nil {
		return nil
	}
	for len(path) > len(n.prefix) {
		i := childIndex(n, path[len(n.prefix)])
		if i == len(n.children) {
			return nil
		}
		child := n.children[i]
		if strings.HasPrefix(child.prefix, path) {
			return child
		}
		if !strings.HasPrefix(path, child.prefix) {
			return nil
		}
		n = child
	}
	return n
}
func (t *summaryTree) exact(collection, location string) *summaryZone {
	n := t.lookup(collection, location)
	if n != nil && n.prefix == summaryPath(location) {
		return n
	}
	return nil
}
func (t *summaryTree) setDirect(collection, location string, value *Abelian, seq uint64) *summaryZone {
	n := t.ensure(collection, location)
	if !n.source {
		n.source = true
		t.sources++
	}
	if seq >= n.applied && seq >= n.folded {
		n.direct = value
		n.folded = seq
		n.applied = seq
	}
	return n
}
func (n *summaryZone) recompute() {
	if !n.owned {
		if n.remote != nil {
			n.total = n.remote.value
		} else {
			n.total = emptySummaryValue
		}
		return
	}
	if len(n.children) == 0 {
		if n.direct != nil {
			n.total = n.direct
		} else {
			n.total = emptySummaryValue
		}
		return
	}
	if len(n.children) == 1 && (n.direct == nil || n.direct.IsEmpty()) {
		child := n.children[0].total
		if child != nil && (n.direct == nil || len(n.direct.metrics) <= len(child.metrics)) {
			n.total = localContributionValue(child)
			return
		}
	}
	total := NewAbelian(0, nil)
	total.Sum(n.direct)
	for _, child := range n.children {
		total.Sum(localContributionValue(child.total))
	}
	n.total = total
}

// exactLocation is the one location that holds every record below n, or ""
// when there are several. The walk stops at the first zone that splits; a
// remote child answers with the location its holder sent.
func (n *summaryZone) exactLocation() string {
	for n != nil {
		if !n.owned {
			if n.remote == nil {
				return ""
			}
			return n.remote.exact
		}
		var next *summaryZone
		parts := 0
		if n.direct != nil && n.direct.Count() > 0 {
			parts++
		}
		for _, child := range n.children {
			if child.total != nil && child.total.Count() > 0 {
				parts++
				next = child
			}
		}
		if parts != 1 {
			return ""
		}
		if next == nil {
			return n.prefix
		}
		n = next
	}
	return ""
}

func (n *summaryZone) applyDelta(seq uint64, add, remove *Abelian) bool {
	if seq <= n.folded {
		return false
	}
	if n.direct == nil {
		n.direct = NewAbelian(0, nil)
	} else {
		n.direct = n.direct.Clone()
	}
	n.direct.Sum(add)
	n.direct.Substract(remove)
	n.applied = max(n.applied, seq)
	return true
}

// applyFold replaces direct with a snapshot taken at seq. Concurrent first
// writes into a zone each read one, and may reach here newest first: an older
// snapshot than the last fold or delta lacks rows already counted, and the
// deltas it misses were skipped against the newer fold.
func (n *summaryZone) applyFold(seq uint64, direct *Abelian) bool {
	if seq < n.applied || seq < n.folded {
		return false
	}
	n.direct = direct
	n.folded = seq
	return true
}
func (t *summaryTree) walk(fn func(string, *summaryZone)) {
	if t == nil {
		return
	}
	var visit func(string, *summaryZone)
	visit = func(c string, n *summaryZone) {
		fn(c, n)
		for _, child := range n.children {
			visit(c, child)
		}
	}
	for c, root := range t.roots {
		visit(c, root)
	}
}
func (t *summaryTree) recompute() {
	var visit func(*summaryZone)
	visit = func(n *summaryZone) {
		for _, c := range n.children {
			visit(c)
		}
		n.recompute()
	}
	for _, root := range t.roots {
		visit(root)
	}
}
func newerContribution(old, in summaryContribution) bool {
	if old.holder != in.holder {
		return true
	}
	if in.epoch != old.epoch {
		return in.epoch > old.epoch
	}
	if in.generation != old.generation {
		return in.generation > old.generation
	}
	return in.revision > old.revision
}
func (t *summaryTree) remoteValue(key Key, value summaryContribution) *summaryZone {
	n := t.ensure(key.Collection, key.Location)
	copy := value
	n.remote = &copy
	n.recompute()
	return n
}
