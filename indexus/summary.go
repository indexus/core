package indexus

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"sync"
	"time"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/mesh"
	"github.com/indexus/go-indexus-core/internal/storage"
)

const (
	summaryRemoteWindow = time.Second
	summaryRetryAfter   = 3 * time.Second
	summaryRetryCap     = 30 * time.Second
	summaryRPCTimeout   = 2 * time.Second
	// Boundary reconcile must outpace handoff storms: a one-minute cadence
	// left root lag stranded for the whole drain after soft topology races.
	summaryBoundaryReconcileEvery = 5 * time.Second
	summaryInventoryEvery         = 5 * time.Minute
	summaryContributionHops       = 64
	summaryContributionBatch      = 512
	// summaryFullTicksAfterChange is how many consecutive Update ticks run the
	// boundary reconciliation after an authority change.
	summaryFullTicksAfterChange = 5
)

// summaryContribution is one child's absolute versioned total as retained by
// its parent. Replacing it is the only allowed update; a bare delta is not.
type summaryContribution struct {
	epoch      uint64
	holder     causal.Holder
	value      *Abelian
	revision   uint64
	generation uint64
}

// summaryZone is the derived cache of one owned location: its own records plus
// the retained contribution of each direct child.
//
// direct is kept consistent with the durable zone through its sequence
// numbers: folded is the zone sequence of the last inventory snapshot copied
// in, applied the highest mutation sequence folded by exact delta. A delta is
// applied only when its sequence is beyond folded (otherwise the snapshot
// already contains it) and a snapshot replaces direct only when it is at least
// as recent as every applied delta (otherwise a later fold catches up). Any
// interleaving of commits, deltas and folds therefore counts each row once.
type summaryZone struct {
	epoch      uint64
	holder     causal.Holder
	direct     *Abelian
	total      *Abelian
	children   []summaryChildContribution
	revision   uint64
	generation uint64
	folded     uint64
	applied    uint64
}

// summaryChildContribution stores one retained version in a compact sorted list.
// Most spatial prefixes are unary; a separate hash table for each is wasteful.
type summaryChildContribution struct {
	name         string
	contribution summaryContribution
}

// summaryEdge is the child→parent scheduler for a location whose parent lives
// on another vnode: latest pending absolute value, one attempt per window.
type summaryEdge struct {
	pending     *mesh.Contribution
	cancel      func()
	lastAttempt time.Time
	failures    int
}

func (z *summaryZone) recompute() {
	total := NewAbelian(0, nil)
	if z.direct != nil {
		total.Sum(z.direct)
	}
	// Children stay sorted on insertion, preserving the canonical sum order.
	for _, child := range z.children {
		total.Sum(child.contribution.value)
	}
	z.total = total
}

func (z *summaryZone) wire(collection, location string) mesh.Contribution {
	count := 0
	var metrics []float64
	if z.total != nil {
		count = z.total.Count()
		metrics = append([]float64(nil), z.total.Metrics()...)
	}
	return mesh.Contribution{
		Collection: collection,
		Location:   location,
		Epoch:      z.epoch,
		Revision:   z.revision,
		Generation: z.generation,
		Holder:     z.holder,
		Count:      count,
		Metrics:    metrics,
	}
}

// acceptChild replaces a child's contribution. The same holder must present a
// strictly newer (epoch, generation, revision); a different holder is accepted as-is
// because the caller has already checked it is the child's current owner, and
// its revision counter restarts from one.
func acceptChild(zone *summaryZone, child string, incoming summaryContribution) bool {
	i := sort.Search(len(zone.children), func(i int) bool { return zone.children[i].name >= child })
	present := i < len(zone.children) && zone.children[i].name == child
	var old summaryContribution
	if present {
		old = zone.children[i].contribution
	}
	if present && old.holder == incoming.holder {
		if incoming.epoch < old.epoch {
			return false
		}
		if incoming.epoch == old.epoch && incoming.generation < old.generation {
			return false
		}
		if incoming.epoch == old.epoch && incoming.generation == old.generation && incoming.revision <= old.revision {
			return false
		}
	}
	if !present {
		zone.children = append(zone.children, summaryChildContribution{})
		copy(zone.children[i+1:], zone.children[i:])
	}
	zone.children[i] = summaryChildContribution{name: child, contribution: incoming}
	return true
}

func coalesceDecision(lastAttempt, now time.Time, window time.Duration) (sendNow bool, wait time.Duration) {
	if lastAttempt.IsZero() || !now.Before(lastAttempt.Add(window)) {
		return true, 0
	}
	return false, lastAttempt.Add(window).Sub(now)
}

func contributionFromWire(in mesh.Contribution) summaryContribution {
	return summaryContribution{
		epoch: in.Epoch, revision: in.Revision,
		generation: in.Generation,
		holder:     in.Holder,
		value:      NewAbelian(in.Count, append([]float64(nil), in.Metrics...)),
	}
}

func abelianFromRecords(records []storage.Record) *Abelian {
	total := NewAbelian(0, nil)
	sort.Slice(records, func(i, j int) bool { return records[i].ID < records[j].ID })
	for _, record := range records {
		if record.Deleted {
			continue
		}
		total.Sum(NewAbelian(1, record.Metrics))
	}
	return total
}

// recordDelta is the exact change a committed write makes to its zone total.
func recordDelta(record storage.Record, previous *storage.Record) (add, remove *Abelian) {
	if previous != nil && !previous.Deleted {
		remove = NewAbelian(1, previous.Metrics)
	}
	if !record.Deleted {
		add = NewAbelian(1, record.Metrics)
	}
	return add, remove
}

func (m *meshRuntime) ensureZone(collection, location string) *summaryZone {
	if m.zones == nil {
		m.zones = map[Key]*summaryZone{}
	}
	key := Key{Collection: collection, Location: location}
	zone := m.zones[key]
	if zone == nil {
		zone = &summaryZone{direct: NewAbelian(0, nil), total: NewAbelian(0, nil)}
		m.zones[key] = zone
		m.boundaries.note(key)
	}
	return zone
}

// meshOwnsHere checks advisory summary ownership from one cached topology
// snapshot, including the physical placement of this vnode.
func (n *Node) meshOwnsHere(collection, location string) bool {
	cached := n.mesh.topology.Load()
	if cached == nil || !cached.local {
		return false
	}
	zone, err := NewZoneKey(collection, location)
	if err != nil {
		return false
	}
	owner, _ := cached.view.OwnerName(zone.ID)
	return owner == n.Name()
}

// OwnedZoneRows reports the live rows this vnode's derived cache holds for
// each owned leaf zone, without touching the disk. Capacity planners use it
// as a cheap load signal; it is advisory, like every summary.
func (n *Node) OwnedZoneRows() map[Key]int {
	if n.mesh == nil {
		return nil
	}
	n.mesh.summaryMu.Lock()
	defer n.mesh.summaryMu.Unlock()
	out := make(map[Key]int, len(n.mesh.directRows))
	for key, rows := range n.mesh.directRows {
		if rows == 0 || !n.meshOwnsHere(key.Collection, key.Location) {
			continue
		}
		out[key] = rows
	}
	return out
}

// meshReadRoute resolves read routing from current durable placement. A retired cache cannot
// remain a canonical answer merely because this process kept the vnode name.
func (n *Node) meshReadRoute(zone ZoneKey) (Contact, bool, error) {
	snapshot, err := n.mesh.service.Store.CausalRouting()
	if err != nil {
		return nil, false, err
	}
	holder, err := snapshot.Route(zone.ID)
	if err != nil {
		return nil, false, err
	}
	contact, err := n.contactForPlacement(holder.VNode, holder.Host)
	local := holder.VNode == n.Name() && holder.Storage == n.mesh.service.Self.Storage
	return contact, local, err
}

// meshSummaryReady reports that a durable fold has published the summary tree.
// Until then a missing zone is unknown, not empty.
func (n *Node) meshSummaryReady() bool {
	n.mesh.summaryMu.Lock()
	defer n.mesh.summaryMu.Unlock()
	return !n.mesh.lastFold.IsZero()
}

// meshEnsureSummary folds the durable inventory into the summary once, so the
// first read after boot pays for a single scan instead of one scan per zone.
func (n *Node) meshEnsureSummary() bool { return n.meshEnsureSummaryContext(context.Background()) }
func (n *Node) meshEnsureSummaryContext(ctx context.Context) bool {
	if ctx.Err() != nil {
		return false
	}
	if n.meshSummaryReady() {
		return true
	}
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for !n.mesh.refreshMu.TryLock() {
		select {
		case <-ctx.Done():
			return false
		case <-ticker.C:
		}
	}
	defer n.mesh.refreshMu.Unlock()
	if n.meshSummaryReady() {
		return true
	}
	if _, err := n.meshFoldOnAuthorityChangeContext(ctx, true); err != nil {
		return false
	}
	return n.meshSummaryReady()
}

// meshSetFromSummary builds the child list a /sets drill expects for one
// location. Keys are the direct child locations and values are their totals,
// which is the same shape Collection.Add leaves after it shrinks a prefix.
// ok is false only when the summary cannot answer yet.
func (n *Node) meshSetFromSummary(collection, location string) (*Set, bool) {
	n.mesh.summaryMu.Lock()
	ready := !n.mesh.lastFold.IsZero()
	zone := n.mesh.zones[Key{Collection: collection, Location: location}]
	// A zone can appear mid-fold, while ancestors are only partly filled.
	// Answer only after the fold that publishes the tree has finished.
	if !ready {
		n.mesh.summaryMu.Unlock()
		return nil, false
	}
	if zone == nil || (zone.direct != nil && zone.direct.Count() > 0) {
		// Absence in this derived tree is not evidence of an empty durable
		// zone. Direct rows also need their IDs, which totals do not retain.
		n.mesh.summaryMu.Unlock()
		return nil, false
	}
	children := make([]summaryChild, 0, len(zone.children))
	for _, entry := range zone.children {
		name, contrib := entry.name, entry.contribution
		if contrib.value == nil || contrib.value.Count() == 0 {
			continue
		}
		children = append(children, summaryChild{name: name, value: contrib.value.Clone()})
	}
	n.mesh.summaryMu.Unlock()

	set := NewSet()
	for _, child := range children {
		set.Put(child.name, child.value)
	}
	return set, true
}

// summaryChild is one direct child copied out from under summaryMu.
type summaryChild struct {
	name  string
	value *Abelian
}

// summaryOwned reads one owned total. It is the read side of GetAggregates.
func (n *Node) summaryOwned(collection, location string) *Abelian {
	n.mesh.summaryMu.Lock()
	defer n.mesh.summaryMu.Unlock()
	zone := n.mesh.zones[Key{Collection: collection, Location: location}]
	if zone == nil || zone.total == nil {
		return NewAbelian(0, nil)
	}
	return zone.total.Clone()
}

// meshOnLocalWrite folds a committed write into its zone by exact delta and
// marks the zone written. Ancestors are not touched here: the next Update
// folds every written zone into its parents in one pass (meshFoldWrites), so
// a write holds the vnode-wide lock for its own zone only. It never calls the
// network.
func (n *Node) meshOnLocalWrite(record storage.Record, previous *storage.Record, seq uint64) {
	if n.mesh == nil || record.Collection == "" || record.Location == "" {
		return
	}
	add, remove := recordDelta(record, previous)
	if add == nil && remove == nil {
		return
	}
	if !n.meshRefreshLocal(record.Collection, record.Location, func(zone *summaryZone) {
		zone.applyDelta(seq, add, remove)
	}) {
		return
	}
	n.mesh.summaryMu.Lock()
	if n.mesh.written == nil {
		n.mesh.written = map[Key]struct{}{}
	}
	n.mesh.written[Key{Collection: record.Collection, Location: record.Location}] = struct{}{}
	n.mesh.summaryMu.Unlock()
}

// meshFoldWrites hands every zone written since the last call to its parent,
// from the deepest level up, so an ancestor shared by many written zones is
// recomputed once per call rather than once per write.
func (n *Node) meshFoldWrites() { _ = n.meshFoldWritesContext(context.Background()) }
func (n *Node) meshFoldWritesContext(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	n.mesh.summaryMu.Lock()
	written := n.mesh.written
	n.mesh.written = nil
	n.mesh.summaryMu.Unlock()
	// A cancelled fold must leave its source zones queued. Re-folding their
	// absolute summaries is idempotent, including work completed before cancel.
	defer func() {
		if ctx.Err() != nil {
			n.mesh.summaryMu.Lock()
			if n.mesh.written == nil {
				n.mesh.written = map[Key]struct{}{}
			}
			for key := range written {
				n.mesh.written[key] = struct{}{}
			}
			n.mesh.summaryMu.Unlock()
		}
	}()
	levels := map[int]map[Key]struct{}{}
	deepest := 0
	add := func(key Key) {
		// Retain discovered ancestors too. A child already folded into its
		// parent is unchanged on retry, so it cannot rediscover a dirty parent.
		if written == nil {
			written = map[Key]struct{}{}
		}
		written[key] = struct{}{}
		depth := summaryDepth(key.Location)
		if levels[depth] == nil {
			levels[depth] = map[Key]struct{}{}
		}
		levels[depth][key] = struct{}{}
		deepest = max(deepest, depth)
	}
	for key := range written {
		if err := ctx.Err(); err != nil {
			return err
		}
		add(key)
	}
	for depth := deepest; depth > 0; depth-- {
		for key := range levels[depth] {
			if err := ctx.Err(); err != nil {
				return err
			}
			parent, changed := n.meshTellParent(key.Collection, key.Location)
			if changed && n.meshRefreshLocal(key.Collection, parent, nil) {
				add(Key{Collection: key.Collection, Location: parent})
			}
		}
	}
	return ctx.Err()
}

// summaryDepth is a location's distance from the root.
func summaryDepth(location string) int {
	if location == BASE64.Root() {
		return 0
	}
	return len(location)
}

// applyDelta folds one committed mutation unless the zone was already folded
// from a snapshot that contains it.
func (z *summaryZone) applyDelta(seq uint64, add, remove *Abelian) bool {
	if seq <= z.folded {
		return false
	}
	z.direct.Sum(add)
	z.direct.Substract(remove)
	z.applied = max(z.applied, seq)
	return true
}

// applyFold replaces direct with a durable snapshot unless a delta newer than
// that snapshot is already folded in; the next fold catches up.
func (z *summaryZone) applyFold(seq uint64, direct *Abelian) bool {
	if seq < z.applied {
		return false
	}
	z.direct = direct
	z.folded = seq
	return true
}

// meshRefreshZone applies a change to one zone under the lock, re-versions it
// when its total changed, and propagates toward the parent. Ancestors owned by
// this vnode are folded immediately; the first remote edge is coalesced.
func (n *Node) meshRefreshZone(collection, location string, apply func(*summaryZone)) {
	if !n.meshRefreshLocal(collection, location, apply) {
		return
	}
	if parent, changed := n.meshTellParent(collection, location); changed {
		n.meshRefreshZone(collection, parent, nil)
	}
}

// meshRefreshLocal is meshRefreshZone without propagation. It reports whether
// the zone's total changed and it has a parent to tell.
func (n *Node) meshRefreshLocal(collection, location string, apply func(*summaryZone)) bool {
	generation := uint64(0)
	if view := n.mesh.currentView(); view != nil {
		generation = view.Generation
	}
	holder := n.mesh.service.Self

	n.mesh.summaryMu.Lock()
	zone := n.mesh.ensureZone(collection, location)
	if apply != nil {
		apply(zone)
	}
	if n.mesh.directRows == nil {
		n.mesh.directRows = map[Key]int{}
	}
	key := Key{Collection: collection, Location: location}
	if zone.direct == nil || zone.direct.Count() == 0 {
		delete(n.mesh.directRows, key)
	} else {
		n.mesh.directRows[key] = zone.direct.Count()
	}
	previous := zone.total
	zone.recompute()
	unchanged := zone.revision > 0 && previous != nil && previous.IsEqual(zone.total)
	if !unchanged {
		zone.revision++
		zone.epoch = n.mesh.summaryEpoch
		zone.generation = generation
		zone.holder = holder
	}
	n.mesh.summaryMu.Unlock()
	return !unchanged && BASE64.Parent(location) != ""
}

// meshTellParent hands a zone's current total to its parent: folded in place
// when this vnode owns the parent, reporting whether the parent changed, and
// otherwise scheduled on the remote edge.
func (n *Node) meshTellParent(collection, location string) (string, bool) {
	parent := BASE64.Parent(location)
	if parent == "" {
		return "", false
	}
	if !n.meshOwnsHere(collection, parent) {
		n.meshSchedulePush(collection, location)
		return parent, false
	}
	n.mesh.summaryMu.Lock()
	defer n.mesh.summaryMu.Unlock()
	zone := n.mesh.zones[Key{Collection: collection, Location: location}]
	if zone == nil {
		return parent, false
	}
	return parent, acceptChild(n.mesh.ensureZone(collection, parent), location, contributionFromWire(zone.wire(collection, location)))
}

// meshChildHolderCurrent validates the complete certified physical placement.
// A vnode keeps its identity through MOVE; its old storage is no longer a
// source of authoritative contributions once the new placement is known.
func (n *Node) meshChildHolderCurrent(collection, location string, holder causal.Holder) bool {
	zone, err := NewZoneKey(collection, location)
	if err != nil {
		return false
	}
	snapshot, err := n.mesh.service.Store.CausalRouting()
	if err != nil {
		return false
	}
	current, err := snapshot.Route(zone.ID)
	return err == nil && current == holder
}

// meshAcceptWire is the parent side of a contribution. It refuses locations
// whose parent this vnode does not own and ignores holders that are no longer
// the child's owner, so an old authority cannot resurrect a total.
func (n *Node) meshAcceptWire(in mesh.Contribution) error {
	_, err := n.meshAcceptWireChanged(in)
	return err
}

// meshAcceptWireChanged also reports whether the contribution changed the
// parent's retained value, so the repair paths can be told apart.
func (n *Node) meshAcceptWireChanged(in mesh.Contribution) (bool, error) {
	changed, parent, err := n.meshAcceptChild(in)
	if err != nil || !changed {
		return changed, err
	}
	n.meshRefreshZone(in.Collection, parent, nil)
	return true, nil
}

// meshAcceptChild installs one child contribution without walking ancestors.
// Callers that accept many siblings (Contribute batches, polls) defer one
// meshRefreshZone per dirty parent so a 512-wide batch does not pay 512 root
// walks. ErrNotOwner is counted here; soft callers skip it so one misrouted
// edge cannot abort the rest of a batch that already reached this disk.
func (n *Node) meshAcceptChild(in mesh.Contribution) (bool, string, error) {
	if in.Collection == "" || in.Location == "" {
		return false, "", nil
	}
	parent := BASE64.Parent(in.Location)
	if parent == "" {
		return false, "", nil
	}
	if !n.meshOwnsHere(in.Collection, parent) {
		n.mesh.stats.droppedNotOwner.Add(1)
		return false, parent, storage.ErrNotOwner
	}
	// Serialize the placement check with replacement: a delayed old holder
	// cannot pass the check, wait for a new holder to publish, then roll it back.
	n.mesh.summaryMu.Lock()
	defer n.mesh.summaryMu.Unlock()
	if !n.meshChildHolderCurrent(in.Collection, in.Location, in.Holder) {
		n.mesh.stats.droppedStaleHolder.Add(1)
		return false, parent, nil
	}
	n.mesh.stats.accepted.Add(1)
	if !acceptChild(n.mesh.ensureZone(in.Collection, parent), in.Location, contributionFromWire(in)) {
		return false, parent, nil
	}
	return true, parent, nil
}

// meshAcceptContributionBatch accepts every contribution it can. ErrNotOwner
// on one edge does not abort siblings already on this disk, but the RPC still
// returns ErrNotOwner so the sender keeps those edges pending and re-resolves
// them on the next flush (a nil return would clear them and rely on a slow
// poll). Other accept errors fail the batch hard.
func (n *Node) meshAcceptContributionBatch(contributions []mesh.Contribution) error {
	dirty := map[Key]struct{}{}
	notOwner := false
	for _, in := range contributions {
		changed, parent, err := n.meshAcceptChild(in)
		if errors.Is(err, storage.ErrNotOwner) {
			notOwner = true
			continue
		}
		if err != nil {
			return err
		}
		if changed {
			dirty[Key{Collection: in.Collection, Location: parent}] = struct{}{}
		}
	}
	for parent := range dirty {
		n.meshRefreshZone(parent.Collection, parent.Location, nil)
	}
	if notOwner {
		return storage.ErrNotOwner
	}
	return nil
}

// meshExportWire answers summary-get for owned locations only. With
// parentOwner set it returns every owned zone whose parent that vnode owns:
// the reconciliation query a parent sends after an authority change.
func (n *Node) meshExportWire(collection string, locations []string, parentOwner string) []mesh.Contribution {
	view := n.mesh.currentView()
	n.mesh.summaryMu.Lock()
	defer n.mesh.summaryMu.Unlock()
	var out []mesh.Contribution
	if len(locations) > 0 {
		for _, location := range locations {
			if location == "" || !n.meshOwnsHere(collection, location) {
				continue
			}
			if zone := n.mesh.zones[Key{Collection: collection, Location: location}]; zone != nil {
				out = append(out, zone.wire(collection, location))
			}
		}
		return out
	}
	// Remote repair needs owned children crossing to that parent's vnode,
	// not a repeated scan of every local unary spatial prefix.
	if parentOwner != "" && parentOwner != n.Name() && view != nil {
		cached := n.mesh.topology.Load()
		if cached == nil || !cached.local {
			return nil
		}
		for key := range n.mesh.boundaries.forOwner(n.mesh.zones, cached.view, n.Name(), parentOwner) {
			if collection != "" && key.Collection != collection {
				continue
			}
			if zone := n.mesh.zones[key]; zone != nil {
				out = append(out, zone.wire(key.Collection, key.Location))
			}
		}
		return out
	}
	for key, zone := range n.mesh.zones {
		if collection != "" && key.Collection != collection {
			continue
		}
		if !n.meshOwnsHere(key.Collection, key.Location) {
			continue
		}
		if parentOwner != "" {
			parent := BASE64.Parent(key.Location)
			if parent == "" || view == nil {
				continue
			}
			id, err := NewZoneKey(key.Collection, parent)
			if err != nil {
				continue
			}
			if owner, _ := view.OwnerName(id.ID); owner != parentOwner {
				continue
			}
		}
		out = append(out, zone.wire(key.Collection, key.Location))
	}
	return out
}

func (n *Node) meshSchedulePush(collection, location string) {
	if n.mesh == nil || BASE64.Parent(location) == "" {
		return
	}
	n.mesh.summaryMu.Lock()
	zone := n.mesh.zones[Key{Collection: collection, Location: location}]
	if zone == nil {
		n.mesh.summaryMu.Unlock()
		return
	}
	wire := zone.wire(collection, location)
	key := Key{Collection: collection, Location: location}
	if n.mesh.edges == nil {
		n.mesh.edges = map[Key]*summaryEdge{}
	}
	edge := n.mesh.edges[key]
	if edge == nil {
		edge = &summaryEdge{}
		n.mesh.edges[key] = edge
	}
	edge.pending = &wire
	_, wait := coalesceDecision(edge.lastAttempt, time.Now(), summaryRemoteWindow)
	if wait == 0 {
		// The first value also waits one locality window. This bounds remote
		// freshness at one second while allowing unrelated boundary edges to
		// share one RPC instead of each launching an immediate goroutine.
		wait = summaryRemoteWindow
	}
	if edge.cancel == nil {
		edge.cancel = n.meshAfterFunc(wait, func() { n.meshSendEdge(key) })
	}
	n.mesh.summaryMu.Unlock()
}

// meshRepushBoundaries marks for sending every zone this vnode owns whose
// parent is remote and whose parent owner differs between two views (or every
// remote-parent edge when there is no previous view). One flush timer covers
// them all; meshSendEdge then batches per destination host. The scan is
// linear in the derived cache and runs once per topology change.
func (n *Node) meshRepushBoundaries(previous, current *View) {
	if n.mesh == nil || current == nil {
		return
	}
	owner := func(view *View, collection, location string) string {
		if view == nil {
			return ""
		}
		zone, err := NewZoneKey(collection, location)
		if err != nil {
			return ""
		}
		name, _ := view.OwnerName(zone.ID)
		return name
	}
	self := n.Name()
	var first *Key
	n.mesh.summaryMu.Lock()
	for key, zone := range n.mesh.zones {
		parent := BASE64.Parent(key.Location)
		if parent == "" || owner(current, key.Collection, key.Location) != self {
			continue
		}
		parentOwner := owner(current, key.Collection, parent)
		if parentOwner == self || parentOwner == "" || parentOwner == owner(previous, key.Collection, parent) {
			continue
		}
		if n.mesh.edges == nil {
			n.mesh.edges = map[Key]*summaryEdge{}
		}
		edge := n.mesh.edges[key]
		if edge == nil {
			edge = &summaryEdge{}
			n.mesh.edges[key] = edge
		}
		wire := zone.wire(key.Collection, key.Location)
		edge.pending = &wire
		if first == nil {
			k := key
			first = &k
		}
	}
	if first != nil {
		key := *first
		edge := n.mesh.edges[key]
		if edge.cancel == nil {
			edge.cancel = n.meshAfterFunc(summaryRemoteWindow, func() { n.meshSendEdge(key) })
		}
	}
	n.mesh.summaryMu.Unlock()
}

func (n *Node) meshAfterFunc(d time.Duration, fn func()) func() {
	timer := time.AfterFunc(d, fn)
	return func() { timer.Stop() }
}

type pendingSummaryEdge struct {
	key          Key
	contribution mesh.Contribution
}

// meshSendEdge flushes every pending remote edge in host-sized batches. Any
// edge timer may trigger the flush; concurrent triggers coalesce into the
// in-flight pass plus one follow-up so a slow flush cannot stack identical
// full-edge scans. Hosts are pushed in parallel. Failure keeps only the
// affected batch pending, while success clears a value only if nothing newer
// replaced it meanwhile.
func (n *Node) meshSendEdge(_ Key) {
	if n.mesh == nil {
		return
	}
	n.mesh.pushMu.Lock()
	if n.mesh.pushing {
		n.mesh.pushAgain = true
		n.mesh.pushMu.Unlock()
		return
	}
	n.mesh.pushing = true
	n.mesh.pushMu.Unlock()

	for {
		n.meshFlushPendingEdges()
		n.mesh.pushMu.Lock()
		if !n.mesh.pushAgain {
			n.mesh.pushing = false
			n.mesh.pushMu.Unlock()
			return
		}
		n.mesh.pushAgain = false
		n.mesh.pushMu.Unlock()
	}
}

func (n *Node) meshFlushPendingEdges() {
	began := time.Now()
	defer func() {
		elapsed := time.Since(began).Milliseconds()
		n.mesh.stats.flushes.Add(1)
		n.mesh.stats.flushLastMS.Store(elapsed)
		for {
			seen := n.mesh.stats.flushMaxMS.Load()
			if elapsed <= seen || n.mesh.stats.flushMaxMS.CompareAndSwap(seen, elapsed) {
				break
			}
		}
	}()

	n.mesh.summaryMu.Lock()
	pending := make([]pendingSummaryEdge, 0, len(n.mesh.edges))
	now := time.Now()
	for key, edge := range n.mesh.edges {
		if edge == nil || edge.pending == nil {
			continue
		}
		if edge.cancel != nil {
			edge.cancel()
			edge.cancel = nil
		}
		pending = append(pending, pendingSummaryEdge{key: key, contribution: *edge.pending})
		edge.lastAttempt = now
	}
	n.mesh.summaryMu.Unlock()
	if len(pending) == 0 {
		return
	}

	replica, err := n.meshReplica()
	failures := make(map[Key]error, len(pending))
	byHost := map[string][]pendingSummaryEdge{}
	for _, item := range pending {
		if err != nil {
			failures[item.key] = err
			continue
		}
		parent := BASE64.Parent(item.contribution.Location)
		holder, resolveErr := meshResolveHolder(replica, item.contribution.Collection, parent)
		if resolveErr != nil {
			failures[item.key] = resolveErr
			continue
		}
		if holder == n.mesh.service.Self {
			failures[item.key] = n.meshAcceptWire(item.contribution)
			continue
		}
		byHost[holder.Host] = append(byHost[holder.Host], item)
	}
	hosts := make([]string, 0, len(byHost))
	for host := range byHost {
		hosts = append(hosts, host)
	}
	sort.Strings(hosts)

	type hostOutcome struct {
		failures map[Key]error
	}
	outcomes := make([]hostOutcome, len(hosts))
	var wg sync.WaitGroup
	for i, host := range hosts {
		wg.Add(1)
		go func(i int, host string, items []pendingSummaryEdge) {
			defer wg.Done()
			local := make(map[Key]error, len(items))
			for start := 0; start < len(items); start += summaryContributionBatch {
				part := items[start:min(start+summaryContributionBatch, len(items))]
				contributions := make([]mesh.Contribution, len(part))
				for j := range part {
					contributions[j] = part[j].contribution
				}
				batchErr := n.meshPushContributions(host, contributions)
				n.mesh.stats.pushBatches.Add(1)
				// NotOwner means at least one edge targeted a parent that
				// already handed off; the sender must re-resolve. It is not a
				// transport failure.
				if batchErr != nil && !errors.Is(batchErr, storage.ErrNotOwner) {
					n.mesh.stats.pushFailures.Add(1)
				}
				for _, item := range part {
					local[item.key] = batchErr
				}
			}
			outcomes[i] = hostOutcome{failures: local}
		}(i, host, byHost[host])
	}
	wg.Wait()
	for _, outcome := range outcomes {
		for key, batchErr := range outcome.failures {
			failures[key] = batchErr
		}
	}

	n.mesh.summaryMu.Lock()
	defer n.mesh.summaryMu.Unlock()
	for _, item := range pending {
		edge := n.mesh.edges[item.key]
		if edge == nil {
			continue
		}
		if failures[item.key] != nil {
			edge.failures++
			if edge.cancel == nil {
				wait := summaryRetryAfter << min(edge.failures-1, 8)
				key := item.key
				edge.cancel = n.meshAfterFunc(min(wait, summaryRetryCap), func() { n.meshSendEdge(key) })
			}
			continue
		}
		edge.failures = 0
		sent := item.contribution
		if edge.pending != nil && edge.pending.Epoch == sent.Epoch && edge.pending.Revision == sent.Revision && edge.pending.Generation == sent.Generation && edge.pending.Holder == sent.Holder {
			edge.pending = nil
			continue
		}
		if edge.pending != nil && edge.cancel == nil {
			_, wait := coalesceDecision(edge.lastAttempt, time.Now(), summaryRemoteWindow)
			if wait == 0 {
				wait = time.Millisecond
			}
			key := item.key
			edge.cancel = n.meshAfterFunc(wait, func() { n.meshSendEdge(key) })
		}
	}
}

func (n *Node) meshPushContribution(in mesh.Contribution) error {
	parent := BASE64.Parent(in.Location)
	replica, err := n.meshReplica()
	if err != nil {
		return err
	}
	holder, err := meshResolveHolder(replica, in.Collection, parent)
	if err != nil {
		return err
	}
	if holder == n.mesh.service.Self {
		// The parent moved here between the scheduling of this edge and its
		// send. The service's own Handle ignores summary kinds (they are the
		// node's business), so a self-addressed exchange would report success
		// while dropping the contribution; accept it as an arriving one.
		return n.meshAcceptWire(in)
	}
	return n.meshPushContributions(holder.Host, []mesh.Contribution{in})
}

func (n *Node) meshPushContributions(host string, contributions []mesh.Contribution) error {
	if len(contributions) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), summaryRPCTimeout)
	defer cancel()
	_, err := n.mesh.service.Exchange(ctx, host, mesh.Request{
		Kind:          mesh.KindSummaryContribute,
		Contributions: contributions,
	})
	return err
}

func (n *Node) meshReplica() (storage.RoutingSnapshot, error) {
	replica, err := n.mesh.service.Store.CausalRouting()
	return replica, err
}

func meshResolveHolder(replica storage.RoutingSnapshot, collection, location string) (causal.Holder, error) {
	zone, err := NewZoneKey(collection, location)
	if err != nil {
		return causal.Holder{}, err
	}
	return replica.Route(zone.ID)
}

func (n *Node) meshFlushPending() {
	n.mesh.summaryMu.Lock()
	keys := make([]Key, 0, len(n.mesh.edges))
	for key, edge := range n.mesh.edges {
		if edge != nil && edge.pending != nil {
			keys = append(keys, key)
		}
	}
	n.mesh.summaryMu.Unlock()
	for _, key := range keys {
		n.meshSendEdge(key)
	}
}

// meshFoldLocalInventory rebuilds every owned zone's direct total from the
// durable inventory, using each zone's sequence to stay consistent with the
// deltas applied concurrently by writes.
func (n *Node) meshFoldLocalInventory(view *View) (bool, error) {
	return n.meshFoldLocalInventoryContext(context.Background(), view)
}
func (n *Node) meshFoldLocalInventoryContext(ctx context.Context, view *View) (bool, error) {
	// The plain inventory lists the zones this disk can currently write and
	// silently skips frozen or uninstalled ones. A derived cache wants exactly
	// that: fold what is writable now; a region still in transfer is folded by
	// the install that mounts it. CausalInventory would instead refuse the whole
	// read while any sibling transfer is frozen.
	rows, err := n.mesh.service.Store.InventoryContext(ctx, false)
	if err != nil {
		return false, err
	}
	seen := map[Key][]storage.Record{}
	sequences := map[Key]uint64{}
	for _, zone := range rows {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		owner, _ := view.OwnerName(zone.Zone.ID)
		if owner != n.Name() {
			continue
		}
		key := Key{Collection: zone.Zone.Collection, Location: zone.Zone.Location}
		seen[key] = append(seen[key], zone.Records...)
		sequences[key] = max(sequences[key], zone.Seq)
	}
	keys := make([]Key, 0, len(seen))
	for key := range seen {
		keys = append(keys, key)
	}
	// Deepest locations first so a parent folded in the same pass already holds
	// its children's refreshed contributions.
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].Collection != keys[j].Collection {
			return keys[i].Collection < keys[j].Collection
		}
		if len(keys[i].Location) != len(keys[j].Location) {
			return len(keys[i].Location) > len(keys[j].Location)
		}
		return keys[i].Location < keys[j].Location
	})
	repaired, skipped := 0, len(rows)-len(seen)
	complete := true
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		direct := abelianFromRecords(seen[key])
		seq := sequences[key]
		n.meshRefreshZone(key.Collection, key.Location, func(zone *summaryZone) {
			if zone.direct != nil && zone.direct.Count() != direct.Count() {
				repaired++
			}
			if !zone.applyFold(seq, direct) {
				complete = false
			}
		})
	}
	if foldTrace {
		fmt.Fprintf(os.Stderr, "fold node=%s inventory=%d owned=%d not-owned-by-view=%d repaired=%d\n", n.Name(), len(rows), len(seen), skipped, repaired)
	}
	return complete, nil
}

// foldTrace prints, on stderr, every zone whose durable inventory disagrees
// with the derived cache at fold time. It is a diagnostic for the incremental
// path, enabled with INDEXUS_FOLD_TRACE=1.
var foldTrace = os.Getenv("INDEXUS_FOLD_TRACE") != ""

// meshAuthorityDigest changes whenever membership, certificates or local
// installs change: the moments a parent may have gained or lost children.
func (n *Node) meshAuthorityDigest() (causal.Digest, error) {
	snapshot, err := n.mesh.service.Store.CausalRouting()
	if err != nil {
		return causal.Digest{}, err
	}
	return snapshot.AuthorityDigest(), nil
}

// meshFoldOnAuthorityChange rebuilds owned zones from the durable inventory
// when membership, certificates or local installs changed since the last fold.
// A handoff install is a local durable commit like a write: the zones it
// mounts must be visible to summaries without waiting for a maintenance tick.
// It returns whether a fold ran, so the caller can skip a redundant rescan.
func (n *Node) meshFoldOnAuthorityChange(force bool) (bool, error) {
	return n.meshFoldOnAuthorityChangeContext(context.Background(), force)
}
func (n *Node) meshFoldOnAuthorityChangeContext(ctx context.Context, force bool) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	snapshot, err := n.mesh.service.Store.CausalRouting()
	if err != nil {
		return false, err
	}
	digest := snapshot.AuthorityDigest()
	n.mesh.summaryMu.Lock()
	due := force || len(n.mesh.zones) == 0 || digest != n.mesh.lastFoldDigest || n.mesh.lastFold.IsZero() || time.Since(n.mesh.lastFold) >= summaryInventoryEvery
	if !due {
		n.mesh.summaryMu.Unlock()
		return false, nil
	}
	n.mesh.foldAttempt++
	attempt := n.mesh.foldAttempt
	n.mesh.summaryMu.Unlock()
	complete, err := n.meshFoldLocalInventoryContext(ctx, snapshot.Current())
	n.mesh.finishInventoryFold(attempt, digest, complete && err == nil)
	if err != nil {
		return false, err
	}
	return true, nil
}

func (m *meshRuntime) finishInventoryFold(attempt uint64, digest causal.Digest, complete bool) {
	m.summaryMu.Lock()
	defer m.summaryMu.Unlock()
	if attempt != m.foldAttempt {
		return
	}
	if complete {
		m.lastFoldDigest = digest
		m.lastFold = time.Now()
	} else {
		// A stale snapshot is unfinished work, retried on the next tick.
		m.lastFold = time.Time{}
	}
}

// meshUpdateSummaries is the repair path behind the worker's Update. Every
// tick folds the zones written since the last one into their ancestors and
// flushes pending pushes. Polling known children and discovering boundary
// children run only on the slower boundary cadence; durable inventory folding
// has its own still slower cadence, plus startup and authority-change triggers.
// Errors leave previous totals in place.
func (n *Node) meshUpdateSummaries() error {
	defer n.meshScheduleCompaction()
	n.mesh.refreshMu.Lock()
	defer n.mesh.refreshMu.Unlock()

	if err := n.meshRefreshViewIfChanged(); err != nil {
		return err
	}
	digest, err := n.meshAuthorityDigest()
	if err != nil {
		return err
	}
	n.mesh.summaryMu.Lock()
	if digest != n.mesh.lastDigest {
		n.mesh.fullTicks = summaryFullTicksAfterChange
	}
	full := len(n.mesh.zones) == 0 || n.mesh.fullTicks > 0 || n.mesh.lastReconcile.IsZero() || time.Since(n.mesh.lastReconcile) >= summaryBoundaryReconcileEvery
	if n.mesh.fullTicks > 0 {
		n.mesh.fullTicks--
	}
	n.mesh.summaryMu.Unlock()

	n.meshFoldWrites()
	if _, err := n.meshFoldOnAuthorityChange(false); err != nil {
		return err
	}
	n.meshFlushPending()
	var failed error
	if full {
		failed = n.meshPollKnownChildren()
		if err := n.meshPollRemoteHosts(); err != nil {
			failed = errors.Join(failed, err)
		} else {
			n.mesh.summaryMu.Lock()
			n.mesh.lastDigest = digest
			n.mesh.lastReconcile = time.Now()
			n.mesh.summaryMu.Unlock()
		}
	}
	return failed
}

// meshPollKnownChildren asks the current owner of every retained remote child
// for its latest value, batched per host and collection.
func (n *Node) meshPollKnownChildren() error {
	type edge struct{ collection, location string }
	n.mesh.summaryMu.Lock()
	var edges []edge
	for key, zone := range n.mesh.zones {
		for _, child := range zone.children {
			edges = append(edges, edge{key.Collection, child.name})
		}
	}
	n.mesh.summaryMu.Unlock()
	if len(edges) == 0 {
		return nil
	}
	replica, err := n.meshReplica()
	if err != nil {
		return err
	}
	sort.Slice(edges, func(i, j int) bool {
		if edges[i].collection != edges[j].collection {
			return edges[i].collection < edges[j].collection
		}
		return edges[i].location < edges[j].location
	})
	type batch struct {
		host, collection string
		locations        []string
	}
	batches := map[string]*batch{}
	var failed error
	for _, e := range edges {
		if !n.meshOwnsHere(e.collection, BASE64.Parent(e.location)) || n.meshOwnsHere(e.collection, e.location) {
			continue
		}
		holder, err := meshResolveHolder(replica, e.collection, e.location)
		if err != nil {
			failed = errors.Join(failed, err)
			continue
		}
		if holder == n.mesh.service.Self {
			continue
		}
		key := holder.Host + "\x00" + e.collection
		b := batches[key]
		if b == nil {
			b = &batch{host: holder.Host, collection: e.collection}
			batches[key] = b
		}
		b.locations = append(b.locations, e.location)
	}
	keys := make([]string, 0, len(batches))
	for key := range batches {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		b := batches[key]
		contributions, err := n.meshGetFromHost(b.host, b.collection, b.locations)
		if err != nil {
			failed = errors.Join(failed, err)
			continue
		}
		n.meshAcceptAll(contributions)
	}
	return failed
}

// meshPollRemoteHosts asks every remote holder for the owned zones whose parent
// this vnode owns. It discovers children that never pushed here, for example
// after a handoff moved the parent.
func (n *Node) meshPollRemoteHosts() error {
	hosts, err := n.meshRemoteHosts()
	if err != nil {
		return err
	}
	var failed error
	for _, host := range hosts {
		contributions, err := n.meshGetFromHost(host, "", nil)
		if err != nil {
			failed = errors.Join(failed, err)
			continue
		}
		n.meshAcceptAll(contributions)
	}
	return failed
}

func (n *Node) meshAcceptAll(contributions []mesh.Contribution) {
	dirty := map[Key]struct{}{}
	for _, contribution := range contributions {
		changed, parent, err := n.meshAcceptChild(contribution)
		if err != nil {
			continue
		}
		if changed {
			n.mesh.stats.pollChanged.Add(1)
			dirty[Key{Collection: contribution.Collection, Location: parent}] = struct{}{}
		}
	}
	for parent := range dirty {
		n.meshRefreshZone(parent.Collection, parent.Location, nil)
	}
}

func (n *Node) meshRemoteHosts() ([]string, error) {
	snapshot, err := n.mesh.service.Store.CausalRouting()
	if err != nil {
		return nil, err
	}
	grants, err := snapshot.Grants(causal.Region{})
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	var hosts []string
	for _, grant := range grants {
		if grant.Holder.Host == "" || grant.Holder.Host == n.mesh.service.Self.Host || seen[grant.Holder.Host] {
			continue
		}
		seen[grant.Holder.Host] = true
		hosts = append(hosts, grant.Holder.Host)
	}
	sort.Strings(hosts)
	return hosts, nil
}

// meshGetFromHost fetches contributions from one remote holder. Without
// explicit locations it asks for the zones whose parent this vnode owns.
func (n *Node) meshGetFromHost(host, collection string, locations []string) ([]mesh.Contribution, error) {
	ctx, cancel := context.WithTimeout(context.Background(), summaryRPCTimeout)
	defer cancel()
	request := mesh.Request{Kind: mesh.KindSummaryGet, Locations: locations}
	if collection != "" {
		zone, err := NewZoneKey(collection, BASE64.Root())
		if err != nil {
			return nil, err
		}
		request.Zone = zone
	}
	if len(locations) == 0 {
		request.TargetVNode = n.mesh.service.VNode
	}
	response, err := n.mesh.service.Exchange(ctx, host, request)
	n.mesh.stats.pollCalls.Add(1)
	if err != nil {
		n.mesh.stats.pollFailures.Add(1)
		return nil, err
	}
	return response.Contributions, nil
}
