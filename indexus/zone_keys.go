package indexus

import (
	"strings"

	"github.com/indexus/go-indexus-core/internal/wire"
)

// zoneKeyDepth is how far below a zone a key may reach (query.md, "Keys of a
// zone"): 4 characters, 24 bits, cover the 4 binary levels the SDK walk
// splits a cell into (MAX_VIRTUAL_CHILD_DEPTH_DELTA) for up to 4 dimensions.
const zoneKeyDepth = 4

// groupKey is the key of the records below child, one character under path:
// their one location when they have one, cut zoneKeyDepth characters below
// path, else child itself.
func groupKey(path, child, exact string) string {
	if len(exact) <= len(child) || !strings.HasPrefix(exact, child) {
		return child
	}
	return exact[:min(len(exact), len(path)+zoneKeyDepth)]
}

// zoneGroups builds the keys of one zone from its records, as the owner's
// summary would: the zone itself for the records placed exactly there, and
// one key per child character.
type zoneGroups struct {
	path   string
	self   *Abelian
	groups map[byte]*zoneGroup
	order  []byte
}

type zoneGroup struct {
	exact string
	value *Abelian
}

func newZoneGroups(location string) *zoneGroups {
	return &zoneGroups{path: summaryPath(location), groups: map[byte]*zoneGroup{}}
}

func (g *zoneGroups) add(location string, weight float64, metrics []float64) {
	value := wire.NewAbelian(itemCount(weight), metrics)
	if location == g.path {
		if g.self == nil {
			g.self = wire.NewAbelian(0, nil)
		}
		g.self.Sum(value)
		return
	}
	c := location[len(g.path)]
	group := g.groups[c]
	if group == nil {
		g.groups[c] = &zoneGroup{exact: location, value: value}
		g.order = append(g.order, c)
		return
	}
	if group.exact != location {
		group.exact = ""
	}
	group.value.Sum(value)
}

func (g *zoneGroups) set() *Set {
	set := wire.NewSet()
	if g.self != nil {
		set.Put(summaryLocation(g.path), g.self)
	}
	for _, c := range g.order {
		group := g.groups[c]
		set.Put(groupKey(g.path, g.path+string(c), group.exact), group.value)
	}
	return set
}
