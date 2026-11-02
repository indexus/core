package indexus

import (
	"fmt"
	"sync"
)

// Gate serializes apply vs freeze. Frozen writes are parked, not ACKed.
type Gate struct {
	mu     sync.Mutex
	frozen map[Key]struct{}
	parked []*Item
}

func NewGate() *Gate {
	return &Gate{frozen: make(map[Key]struct{})}
}

func (g *Gate) Freeze(key Key) {
	if g == nil {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.frozen == nil {
		g.frozen = make(map[Key]struct{})
	}
	g.frozen[key] = struct{}{}
}

func (g *Gate) Unfreeze(key Key) {
	if g == nil {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.frozen, key)
}

func hasPrefixLoc(item, zone string) bool {
	root := BASE64.Root()
	if zone == "" || zone == root {
		return true
	}
	if item == zone {
		return true
	}
	return len(item) > len(zone) && item[:len(zone)] == zone
}

// AllowMaterialize is the parent structural gate: creating a GPS child is a
// mutation of the parent zone and must see the same freeze/mirror fence.
func (g *Gate) AllowMaterialize(collection, childLocation string) error {
	if g.Frozen(collection, childLocation) {
		return fmt.Errorf("parent frozen: child MATERIALIZE parked")
	}
	return nil
}

func (g *Gate) Frozen(collection, location string) bool {
	if g == nil {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	for key := range g.frozen {
		if key.Collection == collection && hasPrefixLoc(location, key.Location) {
			return true
		}
	}
	return false
}

// Park stores a write that must not be ACKed until activation.
func (g *Gate) Park(item *Item) {
	if g == nil || item == nil {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	clone := *item
	g.parked = append(g.parked, &clone)
}

func (g *Gate) TakeParked() []*Item {
	if g == nil {
		return nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	out := g.parked
	g.parked = nil
	return out
}

// CollectionStore adapts Collection to Store.
type CollectionStore struct {
	Name string
	C    *Collection
}

func (s CollectionStore) ListChildren(zone ZoneKey) []ZoneKey {
	if s.C == nil {
		return nil
	}
	seen := map[string]struct{}{}
	var out []ZoneKey
	add := func(loc string) {
		if loc == "" || loc == zone.Location {
			return
		}
		if _, ok := seen[loc]; ok {
			return
		}
		seen[loc] = struct{}{}
		k, err := NewZoneKey(zone.Collection, loc)
		if err != nil {
			return
		}
		out = append(out, k)
	}
	for loc := range s.C.OwnedChildren(zone.Location) {
		add(loc)
	}
	s.C.Browse(func(string) {}, func(parent, child string, _ Handoff) {
		if parent == zone.Location {
			add(child)
		}
	})
	return out
}

func (s CollectionStore) IterDirectItems(zone ZoneKey, visit func(*Item)) {
	if s.C == nil || visit == nil {
		return
	}
	skip := func(loc string) bool {
		if loc == zone.Location {
			return false
		}
		hit := false
		s.C.Browse(func(owned string) {
			if hit || owned == "" || owned == zone.Location {
				return
			}
			under := zone.Location == BASE64.Root() || zone.Location == "" ||
				Covers(zone.Collection, zone.Location, zone.Collection, owned)
			if !under {
				return
			}
			if loc == owned || Covers(zone.Collection, owned, zone.Collection, loc) {
				hit = true
			}
		}, func(string, string, Handoff) {})
		return hit
	}
	s.C.Traverse(zone.Location, func(string, *Abelian) {}, func(_, loc, id string, ab *Abelian) {
		if skip(loc) {
			return
		}
		var metrics []float64
		if ab != nil {
			metrics = append([]float64(nil), ab.Metrics()...)
		}
		visit(&Item{Collection: zone.Collection, Location: loc, Id: id, Metrics: metrics})
	})
	for _, it := range s.C.TombstonesUnder(zone.Location) {
		if it == nil || skip(it.Location) {
			continue
		}
		visit(it)
	}
}

func CollectionSeq(c *Collection) Seq {
	if c == nil {
		return 0
	}
	return Seq(c.Seq())
}

// ChildMarker records that a GPS child exists. It is not an ownership table:
// owner(parent) and owner(child) are independent XOR evaluations.
type ChildMarker struct {
	Location  string
	ItemCount int
	Bytes     int
}

// Handoff records that a direct child zone is served elsewhere.
type Handoff struct {
	Peer string // holder name; "" = anonymous/legacy
	At   int64  // unix tick when marked
}

// Blocks reports whether the mark names an authority. Anonymous marks are
// topology hints only and never block a write; Claim or a transfer ACK must
// name the holder first.
func (h Handoff) Blocks() bool {
	return h.Peer != ""
}

// Delegation is what a node publishes about one zone it owns; Ownership is that
// map for a whole collection, keyed by location.
type Delegation map[string]Handoff
type Ownership map[string]Delegation
