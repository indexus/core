package causal

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"sync"

	"github.com/indexus/go-indexus-core/internal/tree"
)

type Dot struct {
	Actor    string
	Sequence uint64
}

// Frontier acknowledges contiguous validated operations only. Seeing A:3 before
// A:2 must not tell a peer to discard the missing operation.
type Frontier map[string]uint64
type ActivationRecord struct {
	VNode        tree.VNodeDescriptor
	Op           Dot
	Dependencies Frontier
	Holder       Holder
	Proof        []Token
	ZoneProof    []ZoneRef
}
type TopologyDelta struct {
	Checkpoint    *TopologyCheckpoint `json:",omitempty"`
	Skipped       []Dot               `json:",omitempty"`
	Intents       []JoinIntent
	Placements    []PlacementRecord
	Activations   []ActivationRecord
	Certificates  []Certificate
	ZoneTransfers []ZoneTransfer
	Retirements   []RetirementRecord `json:",omitempty"`
}
type TopologyStore interface {
	Current() *tree.View
	Merge(TopologyDelta) error
	Frontier() Frontier
	DeltaSince(Frontier) TopologyDelta
	Digest() Digest
}

// TopologyReplica is a grow-only set of certified activations. Pending records
// survive reordering but do not appear in Current or the acknowledged frontier.
// Publication is separate from certificate installation in the data store.
type TopologyReplica struct {
	admitted    map[Digest]struct{}
	intents     map[Digest]JoinIntent
	moves       map[Digest]PlacementRecord
	mu          sync.RWMutex
	root        tree.VNodeDescriptor
	authority   *Authority
	retirements map[Dot]RetirementRecord
	records     map[Dot]ActivationRecord
	ready       map[Dot]bool
	view        *tree.View               // immutable published membership; guarded by mu
	placements  map[string]placementHead // immutable validated physical endpoints
	forwarding  map[Holder]Holder        // older validated physical endpoints → current endpoint
	holders     holderIndexCache         // leaves of authority, rebuilt when it is replaced
	genesis     Token                    // of authority.Genesis, which never changes: a hash to compute once
}

func NewTopologyReplica(root tree.VNodeDescriptor, genesis Genesis) (*TopologyReplica, error) {
	if root.Name != genesis.Holder.VNode {
		return nil, ErrConflict
	}
	view := tree.NewView(0)
	if err := view.Add(root.Name, root.ID); err != nil {
		return nil, err
	}
	authority, err := NewAuthority(genesis)
	if err != nil {
		return nil, err
	}
	return &TopologyReplica{admitted: map[Digest]struct{}{}, view: view, placements: map[string]placementHead{root.Name: {genesis.Holder, placementOrigin(genesis.Holder)}}, root: root, authority: authority, genesis: genesis.Token(), intents: map[Digest]JoinIntent{}, moves: map[Digest]PlacementRecord{}, retirements: map[Dot]RetirementRecord{}, records: map[Dot]ActivationRecord{}, ready: map[Dot]bool{}}, nil
}
func cloneRecord(r ActivationRecord) ActivationRecord {
	r.Dependencies = maps.Clone(r.Dependencies)
	r.Proof = slices.Clone(r.Proof)
	r.ZoneProof = slices.Clone(r.ZoneProof)
	return r
}

// Clone returns an independent replica in O(1). Published state is never
// mutated in place: Merge validates on copies and swaps them in, so the two
// replicas share immutable maps until either merges.
func (t *TopologyReplica) Clone() *TopologyReplica {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return &TopologyReplica{admitted: t.admitted, intents: t.intents, moves: t.moves, root: t.root, authority: t.authority, genesis: t.genesis, retirements: t.retirements, records: t.records, ready: t.ready, view: t.view, placements: t.placements, forwarding: t.forwarding}
}

func (t *TopologyReplica) Current() *tree.View {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.view.Clone()
}

func (t *TopologyReplica) current(ready map[Dot]bool) (*tree.View, error) {
	retired := make(map[string]tree.ID)
	for dot, r := range t.retirements {
		if ready[dot] {
			retired[r.VNode.Name] = r.VNode.ID
		}
	}
	active := make([]tree.VNodeDescriptor, 0, len(ready)+1)
	active = append(active, t.root)
	for dot := range ready {
		if r, ok := t.records[dot]; ok {
			if _, removed := retired[r.VNode.Name]; !removed {
				active = append(active, r.VNode)
			}
		}
	}
	sort.Slice(active, func(i, j int) bool { return active[i].Name < active[j].Name })
	view, err := tree.NewViewFrom(0, active)
	if err != nil {
		return nil, err
	}
	for _, id := range retired {
		view.ReserveRetired(id)
	}
	return view, nil
}

// Route reads membership and physical placement from the same validated
// replica snapshot. It is a routing hint, never permission to write.
func (t *TopologyReplica) Route(id tree.ID) (Holder, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	name, _ := t.view.OwnerName(id)
	holder, _, err := t.cachedPlacement(name)
	return holder, err
}

// placementHead is a read projection of certified chains, never authority.
// Draft validation continues to use placement(), independent of this cache.
type placementHead struct {
	holder Holder
	tip    Digest
}

type placementLink struct {
	vnode    string
	previous Digest
}

func (t *TopologyReplica) buildPlacements() (map[string]placementHead, map[Holder]Holder) {
	forwarding := map[Holder]Holder{}
	heads := make(map[string]placementHead, len(t.ready)+1)
	heads[t.root.Name] = placementHead{t.authority.Genesis.Holder, placementOrigin(t.authority.Genesis.Holder)}
	for dot := range t.ready {
		if r, ok := t.records[dot]; ok {
			heads[r.VNode.Name] = placementHead{r.Holder, placementOrigin(r.Holder)}
		}
	}
	links := make(map[placementLink]placementHead, len(t.moves))
	for digest, move := range t.moves {
		links[placementLink{move.VNode, move.Previous}] = placementHead{move.To, digest}
	}
	// Validated chains have unique successors. Each link belongs to one vnode
	// and is visited once, including chains whose vnode has since retired.
	for name, head := range heads {
		var previous []Holder
		for {
			next, ok := links[placementLink{name, head.tip}]
			if !ok {
				break
			}
			previous = append(previous, head.holder)
			head = next
		}
		for _, old := range previous {
			forwarding[old] = head.holder
		}
		heads[name] = head
	}
	return heads, forwarding
}

func (t *TopologyReplica) cachedPlacement(name string) (Holder, Digest, error) {
	if head, ok := t.placements[name]; ok {
		return head.holder, head.tip, nil
	}
	return Holder{}, Digest{}, ErrDependency
}

// KnowsZoneTransfer reports whether this exact transfer is already known.
func (t *TopologyReplica) KnowsZoneTransfer(z ZoneTransfer) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.authority.KnowsZoneTransfer(z)
}

// OperationClosed: see Authority.Closed.
func (t *TopologyReplica) OperationClosed(operation string) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.authority.Closed(operation)
}

func (t *TopologyReplica) HolderOf(id tree.ID) (Holder, Token, error) {
	return t.holderOf(id, "", "")
}

func (t *TopologyReplica) HolderOfZone(zone tree.ZoneKey) (Holder, Token, error) {
	return t.holderOf(zone.ID, zone.Collection, zone.Location)
}

func (t *TopologyReplica) holderOf(id tree.ID, collection, location string) (Holder, Token, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	index, err := t.holders.of(t.authority)
	if err != nil {
		return t.authority.holderOf(id, collection, location)
	}
	return index.holderOf(id, collection, location)
}

// Grant reads a certified grant; it neither installs bytes nor grants write
// permission. Values are detached (Holder/Region contain no mutable containers).
func (t *TopologyReplica) Grant(token Token) (Grant, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()

	return t.authority.Grant(token)
}

// Leaves returns detached terminal tokens from the validated proof graph.
func (t *TopologyReplica) Leaves(region tree.Region) ([]Token, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.authority.Leaves(region)
}

// ZoneHoldersIn: see Authority.ZoneHoldersIn.
func (t *TopologyReplica) ZoneHoldersIn(region tree.Region) []Holder {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.authority.ZoneHoldersIn(region)
}

func (t *TopologyReplica) Digest() Digest {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return Digest(t.view.Digest)
}
func (t *TopologyReplica) Frontier() Frontier {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.frontier()
}

// dependencyView reconstructs exactly the declared causal context. Sequences
// start at 1 and the frontier is contiguous, so a dependency on actor:seq is
// met exactly when the local frontier has reached it: a hole is refused, and
// no counter supplied by a remote peer is iterated.
func (t *TopologyReplica) dependencyView(frontier Frontier) (*tree.View, error) {
	if !t.frontier().reached(frontier) {
		return nil, ErrDependency
	}
	return t.viewAt(frontier)
}

func (have Frontier) reached(frontier Frontier) bool {
	for actor, seq := range frontier {
		if have[actor] < seq {
			return false
		}
	}
	return true
}

// advance extends the contiguous prefix of one actor after a dot became ready.
func (have Frontier) advance(ready map[Dot]bool, actor string) {
	for ready[Dot{actor, have[actor] + 1}] {
		have[actor]++
	}
}

// waiting lists unpublished activations, least causal context first. A record
// names more context than any record it depends on, so one ordered pass
// publishes a whole history instead of one record per pass.
func (t *TopologyReplica) waiting() []Dot {
	weight := map[Dot]uint64{}
	var out []Dot
	for dot, r := range t.records {
		if t.ready[dot] {
			continue
		}
		for _, seq := range r.Dependencies {
			weight[dot] += seq
		}
		out = append(out, dot)
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if weight[a] != weight[b] {
			return weight[a] < weight[b]
		}
		if a.Actor != b.Actor {
			return a.Actor < b.Actor
		}
		return a.Sequence < b.Sequence
	})
	return out
}

func (t *TopologyReplica) viewAt(frontier Frontier) (*tree.View, error) {
	deps := make(map[Dot]bool, len(t.ready))
	for dot := range t.ready {
		if dot.Sequence <= frontier[dot.Actor] {
			deps[dot] = true
		}
	}
	return t.current(deps)
}

func (t *TopologyReplica) frontier() Frontier {
	out := Frontier{}
	for dot := range t.ready {
		for t.ready[Dot{dot.Actor, out[dot.Actor] + 1}] {
			out[dot.Actor]++
		}
	}
	return out
}
func (t *TopologyReplica) Merge(delta TopologyDelta) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	// Idempotent delivery adds no knowledge. Avoid cloning and revalidating
	// the entire proof graph on every unchanged write reply. Any unknown or
	// conflicting fact still takes the normal atomic validation path below.
	if t.contains(delta) {
		return nil
	}
	authority := t.authority.clone()
	admitted := maps.Clone(t.admitted)
	if admitted == nil {
		admitted = map[Digest]struct{}{}
	}
	if delta.Checkpoint != nil {
		for dot := range t.ready {
			if r, ok := t.records[dot]; ok {
				admitted[Hash(r)] = struct{}{}
			}
			if r, ok := t.retirements[dot]; ok {
				admitted[Hash(r)] = struct{}{}
			}
		}
		for d := range t.moves {
			admitted[d] = struct{}{}
		}
		if err := authority.mergeCheckpoint(delta.Checkpoint.Authority); err != nil {
			return err
		}
		for _, d := range delta.Checkpoint.Admissions {
			admitted[d] = struct{}{}
		}
	}
	for _, dot := range delta.Skipped {
		if !authority.observed.Contains(dot) {
			authority.skipped = append(authority.skipped, dot)
		}
		authority.observed.Observe(dot)
	}
	if err := authority.Merge(delta.Certificates); err != nil {
		return err
	}
	if err := authority.MergeZoneTransfers(delta.ZoneTransfers); err != nil {
		return err
	}
	draft := &TopologyReplica{admitted: admitted, root: t.root, authority: authority, genesis: t.genesis, intents: maps.Clone(t.intents), moves: maps.Clone(t.moves), retirements: maps.Clone(t.retirements), records: maps.Clone(t.records), ready: maps.Clone(t.ready)}
	// Accepted records agree on identity: one ID per name, one name per ID,
	// one holder per name. Two lookups replace a scan of the whole history.
	names := make(map[string]ActivationRecord, len(draft.records))
	ids := make(map[tree.ID]string, len(draft.records))
	for _, old := range draft.records {
		names[old.VNode.Name], ids[old.VNode.ID] = old, old.VNode.Name
	}
	for _, r := range delta.Activations {
		if r.Op.Actor == "" || r.Op.Sequence == 0 || !r.Holder.Valid() || r.Holder.VNode != r.VNode.Name || r.Op.Actor != r.Holder.Storage || r.Dependencies[r.Op.Actor] >= r.Op.Sequence {
			return ErrConflict
		}
		if _, ok := draft.retirements[r.Op]; ok {
			return ErrConflict
		}
		if old, ok := draft.records[r.Op]; ok && Hash(old) != Hash(r) {
			return ErrConflict
		}
		if name, ok := ids[r.VNode.ID]; ok && name != r.VNode.Name {
			return ErrConflict
		}
		if old, ok := names[r.VNode.Name]; ok && (old.VNode != r.VNode || old.Holder != r.Holder) {
			return ErrConflict
		}
		names[r.VNode.Name], ids[r.VNode.ID] = r, r.VNode.Name
		draft.records[r.Op] = cloneRecord(r)
	}
	for _, r := range delta.Retirements {
		if r.VNode.Name == draft.root.Name || r.VNode.Name != r.From.VNode || !r.From.Valid() || r.Op.Actor != r.From.Storage || r.Op.Sequence == 0 || r.Dependencies[r.Op.Actor] >= r.Op.Sequence {
			return ErrConflict
		}
		if _, ok := draft.records[r.Op]; ok {
			return ErrConflict
		}
		if old, ok := draft.retirements[r.Op]; ok && old.Digest() != r.Digest() {
			return ErrConflict
		}
		for _, old := range draft.retirements {
			if old.VNode.Name == r.VNode.Name && old.Digest() != r.Digest() {
				return ErrConflict
			}
		}
		draft.retirements[r.Op] = cloneRetirement(r)
	}
	pendingMoves := append([]PlacementRecord(nil), delta.Placements...)
	waiting, have := draft.waiting(), draft.frontier()
	retiredIDs := map[tree.ID]bool{}
	for dot, r := range draft.retirements {
		if draft.ready[dot] {
			retiredIDs[r.VNode.ID] = true
		}
	}
	for {
		progressed := false
		var nextMoves []PlacementRecord
		for _, move := range pendingMoves {
			if _, accepted := admitted[move.Digest()]; accepted {
				draft.moves[move.Digest()] = move
				progressed = true
				continue
			}
			if err := draft.addPlacement(move); errors.Is(err, ErrDependency) {
				nextMoves = append(nextMoves, move)
			} else if err != nil {
				return err
			} else {
				progressed = true
			}
		}
		pendingMoves = nextMoves
		for _, dot := range waiting {
			r := draft.records[dot]
			if draft.ready[dot] {
				continue
			}
			if _, accepted := admitted[Hash(r)]; accepted {
				draft.ready[dot] = true
				have.advance(draft.ready, dot.Actor)
				progressed = true
				continue
			}
			if !have.reached(r.Dependencies) {
				continue
			}
			base, err := draft.viewAt(r.Dependencies)
			if err != nil {
				continue
			}
			complete := true
			for _, retired := range draft.retirements {
				if retired.VNode.ID == r.VNode.ID && (retired.VNode.Name != r.VNode.Name || r.Op.Sequence > retired.Dependencies[r.Op.Actor]) {
					return ErrConflict
				}
			}
			if err := base.Add(r.VNode.Name, r.VNode.ID); err != nil {
				return err
			}
			cell, err := tree.Cell(base, r.VNode.Name)
			if err != nil {
				return err
			}
			var regions []tree.Region
			for _, token := range r.Proof {
				grant, err := authority.Grant(token)
				if err == ErrDependency {
					complete = false
					break
				}
				if err != nil {
					return err
				}
				if grant.Holder != r.Holder {
					return ErrConflict
				}
				regions = append(regions, grant.Region)
			}
			for _, zone := range r.ZoneProof {
				if !zoneAcquiredBy(authority, zone, r.Holder) {
					complete = false
					break
				}
				regions = append(regions, tree.Point(zone.ID))
			}
			if !complete {
				continue
			}
			// ACT-1: the proof holds at least one installed grant or transferred
			// zone meeting the cell. Complete coverage is not required.
			if !Reaches(cell, regions) {
				return fmt.Errorf("activation proof is empty or misses the XOR cell: %w", ErrConflict)
			}
			// Names and IDs agree across all records (checked on admission) and
			// with the root (checked by base.Add); a retired ID stays reserved.
			if retiredIDs[r.VNode.ID] {
				return errors.New("retired vnode id cannot be reused")
			}
			draft.ready[dot] = true
			have.advance(draft.ready, dot.Actor)
			progressed = true
		}
		for dot, r := range draft.retirements {
			if draft.ready[dot] {
				continue
			}
			if _, accepted := admitted[Hash(r)]; accepted {
				draft.ready[dot] = true
				retiredIDs[r.VNode.ID] = true
				have.advance(draft.ready, dot.Actor)
				progressed = true
				continue
			}
			if err := draft.retirementReady(r); errors.Is(err, ErrDependency) {
				continue
			} else if err != nil {
				return err
			}
			retiredIDs[r.VNode.ID] = true
			draft.ready[dot] = true
			have.advance(draft.ready, dot.Actor)
			progressed = true
		}
		if !progressed {
			break
		}
	}
	if len(pendingMoves) > 0 {
		return ErrDependency
	}
	// Publish a detached immutable view only after the complete draft validates.
	// Certificates and MOVE records alone do not change logical membership.
	view := t.view
	if !maps.Equal(t.ready, draft.ready) {
		var err error
		view, err = draft.current(draft.ready)
		if err != nil {
			return err
		}
	}
	for _, intent := range delta.Intents {
		if fulfilled(view, intent) {
			continue
		}
		if err := draft.validateIntent(intent); err != nil {
			return err
		}
		intent.Dependencies = maps.Clone(intent.Dependencies)
		intent.Plan.Add = slices.Clone(intent.Plan.Add)
		intent.Plan.Changes = slices.Clone(intent.Plan.Changes)
		draft.intents[intent.Digest()] = intent
	}
	if view != t.view {
		for digest, intent := range draft.intents {
			if fulfilled(view, intent) {
				delete(draft.intents, digest) // draft.intents is a private copy
			}
		}
	}
	placements, forwarding := t.placements, t.forwarding
	if !maps.Equal(t.ready, draft.ready) || len(t.moves) != len(draft.moves) {
		placements, forwarding = draft.buildPlacements()
	}
	if draft.authority.base != nil {
		for dot := range draft.ready {
			if r, ok := draft.records[dot]; ok {
				draft.admitted[Hash(r)] = struct{}{}
			}
			if r, ok := draft.retirements[dot]; ok {
				draft.admitted[Hash(r)] = struct{}{}
			}
		}
		for d := range draft.moves {
			draft.admitted[d] = struct{}{}
		}
	}
	t.admitted = draft.admitted
	t.intents = draft.intents
	t.moves = draft.moves
	t.records, t.ready, t.authority = draft.records, draft.ready, draft.authority
	t.retirements = draft.retirements
	t.view = view
	t.placements = placements
	t.forwarding = forwarding
	return nil
}

func (t *TopologyReplica) contains(delta TopologyDelta) bool {
	if delta.Checkpoint != nil && Hash(delta.Checkpoint) != Hash(t.checkpointState()) {
		return false
	}
	for _, dot := range delta.Skipped {
		if !t.authority.observed.Contains(dot) {
			return false
		}
	}
	for _, r := range delta.Retirements {
		if old, ok := t.retirements[r.Op]; !ok || old.Digest() != r.Digest() {
			return false
		}
	}
	for _, intent := range delta.Intents {
		if _, ok := t.intents[intent.Digest()]; !ok && !fulfilled(t.view, intent) {
			return false
		}
	}
	for _, move := range delta.Placements {
		if _, ok := t.moves[move.Digest()]; !ok {
			return false
		}
	}
	for _, activation := range delta.Activations {
		old, ok := t.records[activation.Op]
		if !ok || Hash(old) != Hash(activation) {
			return false
		}
	}
	for _, certificate := range delta.Certificates {
		if !t.authority.knowsCertificate(certificate) {
			return false
		}
	}
	for _, transfer := range delta.ZoneTransfers {
		if !t.authority.KnowsZoneTransfer(transfer) {
			return false
		}
	}
	return true
}

// zoneAcquiredBy checks historical acquisition, just like an activation's token
// proofs. Moving the zone onward cannot revoke a grow-only activation. This
// evidence never installs a grant or changes current writable authority.
func zoneAcquiredBy(authority *Authority, zone ZoneRef, holder Holder) bool {
	if zt, ok := authority.ZoneTransferOf(zone, holder); ok {
		return zt.To == holder
	}
	for _, certificate := range authority.Certificates {
		for _, grant := range certificate.Outputs {
			if grant.Holder == holder && grant.Region.Contains(zone.ID) {
				return true
			}
		}
	}
	return false
}
func (t *TopologyReplica) DeltaSince(frontier Frontier) TopologyDelta {
	t.mu.RLock()
	defer t.mu.RUnlock()
	out := TopologyDelta{Checkpoint: t.checkpointState(), Skipped: slices.Clone(t.authority.skipped)}
	for dot, r := range t.retirements {
		if dot.Sequence > frontier[dot.Actor] {
			out.Retirements = append(out.Retirements, cloneRetirement(r))
		}
	}
	sort.Slice(out.Retirements, func(i, j int) bool {
		a, b := out.Retirements[i].Op, out.Retirements[j].Op
		if a.Actor != b.Actor {
			return a.Actor < b.Actor
		}
		return a.Sequence < b.Sequence
	})
	for _, key := range sortedDigests(t.intents) {
		intent := t.intents[key]
		intent.Dependencies = maps.Clone(intent.Dependencies)
		intent.Plan.Add = slices.Clone(intent.Plan.Add)
		intent.Plan.Changes = slices.Clone(intent.Plan.Changes)
		out.Intents = append(out.Intents, intent)
	}
	for _, key := range sortedDigests(t.moves) {
		move := t.moves[key]
		move.Dependencies = maps.Clone(move.Dependencies)
		move.Proof = slices.Clone(move.Proof)
		out.Placements = append(out.Placements, move)
	}
	for dot, r := range t.records {
		if dot.Sequence > frontier[dot.Actor] {
			out.Activations = append(out.Activations, cloneRecord(r))
		}
	}
	// Certificates have independent causal chains. Include their closure rather
	// than incorrectly treating an activation frontier as a transfer frontier.
	for _, key := range sortedDigests(t.authority.Certificates) {
		c := t.authority.Certificates[key]
		c.Outputs = slices.Clone(c.Outputs)
		c.Additional = slices.Clone(c.Additional)
		out.Certificates = append(out.Certificates, c)
	}
	sort.Slice(out.Activations, func(i, j int) bool {
		a, b := out.Activations[i].Op, out.Activations[j].Op
		if a.Actor == b.Actor {
			return a.Sequence < b.Sequence
		}
		return a.Actor < b.Actor
	})
	certified := map[string]bool{}
	for _, c := range out.Certificates {
		certified[c.Operation] = true
	}
	for _, z := range t.authority.ZoneTransfers {
		if certified[z.Operation] {
			continue
		}
		out.ZoneTransfers = append(out.ZoneTransfers, z)
	}
	sort.Slice(out.ZoneTransfers, func(i, j int) bool {
		a, b := out.ZoneTransfers[i], out.ZoneTransfers[j]
		if a.Operation != b.Operation {
			return a.Operation < b.Operation
		}
		if order := bytes.Compare(a.Zone.ID[:], b.Zone.ID[:]); order != 0 {
			return order < 0
		}
		// Aliased addresses may belong to distinct collections or ancestor
		// paths. Include the complete zone identity in canonical wire order.
		if a.Zone.Collection != b.Zone.Collection {
			return a.Zone.Collection < b.Zone.Collection
		}
		return a.Zone.Location < b.Zone.Location
	})
	return out
}

// Map keys already are the validated immutable content digests. Sorting those
// preserves canonical wire order without re-encoding proofs in a comparator.
func sortedDigests[V any](values map[Digest]V) []Digest {
	keys := make([]Digest, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, func(a, b Digest) int { return bytes.Compare(a[:], b[:]) })
	return keys
}
