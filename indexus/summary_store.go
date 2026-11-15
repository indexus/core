package indexus

import (
	"math"
	"sort"
	"strings"
	"time"

	"github.com/indexus/go-indexus-core/internal/mesh"
	"github.com/indexus/go-indexus-core/internal/tree"
	"github.com/indexus/go-indexus-core/internal/wire"
)

// An owned zone is answered from the store: the sums of its rows, read from the segments,
// corrected by the contributions of children held by other vnodes. No
// summary per zone is kept in memory: only those contributions
// (mesh.incoming, one per remote child) and the boundaries waiting to be
// pushed. A boundary is pushed with the value it has when it is sent.

// incomingBelowLocked lists the remote contributions strictly below a zone
// that are not below another of them: each one's value already holds what
// its subtree sends back to it.
func (n *Node) incomingBelowLocked(collection, location string) []Key {
	path := summaryPath(location)
	var keys []Key
	for key := range n.mesh.incoming {
		if key.Collection == collection && len(key.Location) > len(path) && strings.HasPrefix(key.Location, path) {
			keys = append(keys, key)
		}
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i].Location < keys[j].Location })
	out := keys[:0]
	for _, key := range keys {
		if len(out) > 0 && strings.HasPrefix(key.Location, out[len(out)-1].Location) {
			continue
		}
		out = append(out, key)
	}
	return out
}

// storePart is a sum being corrected: the local rows, minus the local rows
// below remote children, plus those children's values.
type storePart struct {
	value  *Abelian
	exact  string
	local  int64 // local records left in it
	remote int   // remote children with records
}

func (p *storePart) correct(local int64, localValue, remote *Abelian, exact string) {
	p.value.Substract(localValue)
	p.local -= local
	if remote != nil && remote.Count() > 0 {
		p.value.Sum(remote)
		p.remote++
		if p.remote == 1 && p.local == 0 {
			p.exact = exact
		} else {
			p.exact = ""
		}
	}
	if p.local == 0 && p.remote == 0 {
		p.exact = ""
	}
}

// storeValueLocked is a zone's total: every record at or below it, wherever
// it is held, with the one location holding them all or "".
func (n *Node) storeValueLocked(collection, location string) (*Abelian, string, error) {
	store := n.mesh.service.Store
	total, err := store.ZoneTotal(collection, location)
	if err != nil {
		return nil, "", err
	}
	part := &storePart{value: wire.NewAbelian(int(math.Round(total.Weight)), total.Metrics), exact: total.Only, local: total.Count}
	for _, key := range n.incomingBelowLocked(collection, location) {
		local, err := store.ZoneTotal(collection, key.Location)
		if err != nil {
			return nil, "", err
		}
		in := n.mesh.incoming[key]
		part.correct(local.Count, wire.NewAbelian(int(math.Round(local.Weight)), local.Metrics), in.value, in.exact)
	}
	if part.value.Count() == 0 {
		part.exact = ""
	}
	return part.value, part.exact, nil
}

// storeSet answers a read of an owned zone (query.md keys): the records at
// the zone, then one key per child.
func (n *Node) storeSet(collection, location string) (*Set, bool) {
	n.mesh.summaryMu.Lock()
	defer n.mesh.summaryMu.Unlock()
	// Not before the remote children of this authority are known: after a
	// change of authority, until a full poll of the other hosts has run, a
	// read takes the authoritative path.
	view := n.mesh.currentView()
	if n.mesh.summaries == nil || view == nil || n.mesh.summaries.digest != view.Digest || n.mesh.lastFold.IsZero() {
		return nil, false
	}
	if view.Len() > 1 {
		if digest, err := n.meshAuthorityDigest(); err != nil || digest != n.mesh.lastDigest {
			return nil, false
		}
	}
	store := n.mesh.service.Store
	children, err := store.ZoneChildren(collection, location)
	if err != nil {
		return nil, false
	}

	path := summaryPath(location)
	var parts [65]*storePart
	for i, sum := range children {
		parts[i] = &storePart{value: wire.NewAbelian(int(math.Round(sum.Weight)), sum.Metrics), exact: sum.Only, local: sum.Count}
	}
	for _, key := range n.incomingBelowLocked(collection, location) {
		slot := 1 + strings.IndexByte(routingAlphabet, key.Location[len(path)])
		local, err := store.ZoneTotal(collection, key.Location)
		if err != nil || slot < 1 {
			return nil, false
		}
		in := n.mesh.incoming[key]
		parts[slot].correct(local.Count, wire.NewAbelian(int(math.Round(local.Weight)), local.Metrics), in.value, in.exact)
	}
	set := wire.NewSet()
	if parts[0].value.Count() > 0 {
		set.Put(summaryLocation(path), parts[0].value)
	}
	for c := range 64 {
		if part := parts[1+c]; part.value.Count() > 0 {
			child := path + routingAlphabet[c:c+1]
			set.Put(groupKey(path, child, part.exact), part.value)
		}
	}
	return set, true
}

const routingAlphabet = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz-_"

// ownerBelow is the one vnode that owns every zone strictly below a zone
// whose id is id at the given depth, if there is one. A descendant's id
// shares the zone's first 6*depth bits and nothing else.
func ownerBelow(view *tree.View, id ID, depth int) (string, bool) {
	candidates := view.Active
	for bit := 0; bit < 6*depth && len(candidates) > 1; bit++ {
		want := tree.Bit(id, uint8(bit))
		var same []VNodeDescriptor
		for _, v := range candidates {
			if tree.Bit(v.ID, uint8(bit)) == want {
				same = append(same, v)
			}
		}
		if len(same) > 0 {
			candidates = same
		}
	}
	if len(candidates) != 1 {
		return "", false
	}
	return candidates[0].Name, true
}

// storeBoundaries lists the zones of a collection this node holds whose
// parent another vnode holds: what it pushes. The walk goes down only
// where ownership still changes and where this disk has records.
func (n *Node) storeBoundaries(collection string, view *tree.View) []Key {
	me := n.Name()
	store := n.mesh.service.Store
	var out []Key
	var walk func(location string, parentMine bool)
	walk = func(location string, parentMine bool) {
		z, err := NewZoneKey(collection, location)
		if err != nil {
			return
		}
		owner, _ := view.OwnerName(z.ID)
		mine := owner == me
		if mine && !parentMine && location != BASE64.Root() {
			out = append(out, Key{Collection: collection, Location: location})
		}
		path := summaryPath(location)
		below, constant := ownerBelow(view, z.ID, len(path))
		if constant && (below != me || mine) || len(path) >= 16 {
			return // nothing of mine below, or all of it under this zone
		}
		children, err := store.ZoneChildren(collection, location)
		if err != nil {
			return
		}
		for c := range 64 {
			if children[1+c].Count > 0 {
				walk(path+routingAlphabet[c:c+1], mine)
			}
		}
	}
	walk(BASE64.Root(), false)
	return out
}

// storeBoundaryOf is the boundary above a zone this node holds: the
// highest zone of the chain of zones held here that contains it.
func (n *Node) storeBoundaryOf(collection, location string) (Key, bool) {
	view, me := n.mesh.currentView(), n.Name()
	boundary := ""
	for at := location; at != ""; at = BASE64.Parent(at) {
		z, err := NewZoneKey(collection, at)
		if err != nil {
			return Key{}, false
		}
		if owner, _ := view.OwnerName(z.ID); owner != me {
			break
		}
		boundary = at
	}
	if boundary == "" || boundary == BASE64.Root() {
		return Key{}, false
	}
	return Key{Collection: collection, Location: boundary}, true
}

// queueStoreEdgeLocked marks a boundary to push: its value is read from the
// store when the flush sends it.
func (n *Node) queueStoreEdgeLocked(key Key) {
	if n.mesh.edges == nil {
		n.mesh.edges = map[Key]*summaryEdge{}
	}
	edge := n.mesh.edges[key]
	if edge == nil {
		edge = &summaryEdge{}
		n.mesh.edges[key] = edge
	}
	edge.stale = true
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

// storeQueueAboveLocked queues the boundary that holds a zone, if any.
func (n *Node) storeQueueAboveLocked(collection, location string) {
	if key, ok := n.storeBoundaryOf(collection, location); ok {
		n.queueStoreEdgeLocked(key)
	}
}

// storeWireLocked is a boundary's contribution as it stands now.
func (n *Node) storeWireLocked(key Key) (mesh.Contribution, error) {
	value, exact, err := n.storeValueLocked(key.Collection, key.Location)
	if err != nil {
		return mesh.Contribution{}, err
	}
	n.mesh.summaryRevision++
	generation := uint64(0)
	if v := n.mesh.currentView(); v != nil {
		generation = v.Generation
	}
	return mesh.Contribution{Collection: key.Collection, Location: key.Location, Epoch: n.mesh.summaryEpoch, Revision: n.mesh.summaryRevision, Generation: generation, Holder: n.mesh.service.Self, Count: value.Count(), Metrics: append([]float64(nil), value.Metrics()...), Exact: exact}, nil
}

// storeRefreshLocked forgets contributions of children no longer remote or
// no longer current, and queues every boundary: after a bulk, a handoff or
// a change of view.
func (n *Node) storeRefreshLocked(view *tree.View) {
	for key, value := range n.mesh.incoming {
		if !n.meshOwnsHere(key.Collection, BASE64.Parent(key.Location)) || !n.meshChildHolderCurrent(key.Collection, key.Location, value.holder) {
			delete(n.mesh.incoming, key)
		}
	}
	keep := map[Key]bool{}
	for _, collection := range n.mesh.service.Store.Collections() {
		for _, key := range n.storeBoundaries(collection, view) {
			keep[key] = true
			n.queueStoreEdgeLocked(key)
		}
	}
	for key := range n.mesh.edges {
		if !keep[key] {
			delete(n.mesh.edges, key)
			delete(n.mesh.pendingEdges, key)
		}
	}
}

// summaryPath is a location as a prefix of its descendants: "" for the root.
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

// newerContribution: a new holder, or a later epoch, generation or revision.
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
