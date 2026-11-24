package causal

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"

	"github.com/indexus/go-indexus-core/internal/tree"
)

type Digest [32]byte

var ErrConflict = errors.New("conflicting causal authority")
var ErrDependency = errors.New("causal dependency missing")

func Hash(value any) Digest { raw, _ := json.Marshal(value); return sha256.Sum256(raw) }

// Holder binds authority to a particular durable disk incarnation. Restoring an
// empty disk under the same vnode name cannot reacquire its previous authority.
type Holder struct{ VNode, Host, Storage string }

func (h Holder) Valid() bool { return h.VNode != "" && h.Host != "" && h.Storage != "" }

type Grant struct {
	Region tree.Region
	Holder Holder
}
type Token struct {
	Certificate Digest
	Index       int
}

// Certificate consumes one token and partitions it into disjoint outputs, or
// consumes two installed sibling tokens in one local coalescing operation.
// A chain for a particular key has one successor even when other keys split.
// Snapshot seals are bound by DataDigest; authority metadata alone is not an ACK.
type Certificate struct {
	Additional []Token `json:",omitempty"`
	Op         Dot     `json:",omitzero"`
	Cluster    string
	Operation  string
	Previous   Token
	From       Holder
	Outputs    []Grant
	Barrier    uint64
	DataDigest Digest
}

func (c Certificate) Digest() Digest { return Hash(c) }

type Genesis struct {
	Cluster string
	Holder  Holder
}

func (g Genesis) Token() Token { return Token{Certificate: Hash(g)} }

// ZoneRef is a gossiped zone identity used as an ACT-1 proof piece.
type ZoneRef = tree.ZoneKey

// ZoneTransfer is an irreversible, gossiped per-zone authority flip. It does
// not consume the geometric grant; the region certificate does that later.
type ZoneTransfer struct {
	Parent     Token `json:",omitzero"`
	ParentDot  Dot   `json:",omitzero"`
	Operation  string
	Zone       tree.ZoneKey
	From       Holder
	To         Holder
	Seq        uint64
	DataDigest Digest // Commitment to the frozen records and request receipts.
}

func (z ZoneTransfer) Digest() Digest { return Hash(z) }

// Authority is an immutable-proof graph. Installed writable tokens live on disk,
// separately: receiving this graph never grants permission to ACK.
type Authority struct {
	live          map[Token]FrontierGrant
	observed      DotContext
	skipped       []Dot
	base          *AuthorityCheckpoint
	Genesis       Genesis
	Certificates  map[Digest]Certificate
	ZoneTransfers map[Digest]ZoneTransfer
	// Derived lookups over the two maps above. They hold no fact of their own:
	// Add, addZoneTransfer and clone are the only writers of either.
	next   map[Token]Digest     // consumed token -> its unique successor
	closed map[string]bool      // operations completed by a certificate
	byZone map[tree.ID][]Digest // zone transfers by address
	// Zone transfers are comparable values: equal values have equal digests.
	// Knowing a transfer then needs no JSON encoding or hashing, which would
	// otherwise repeat for every in-flight zone on every merged message.
	zoneIndex map[ZoneTransfer]Digest
	// genesis is Genesis.Token(), hashed once: every lookup starts there.
	genesis Token
}

func NewAuthority(root Genesis) (*Authority, error) {
	if root.Cluster == "" || !root.Holder.Valid() {
		return nil, ErrConflict
	}
	return &Authority{live: map[Token]FrontierGrant{root.Token(): {Token: root.Token(), Grant: Grant{Holder: root.Holder}}}, Genesis: root, Certificates: map[Digest]Certificate{}, ZoneTransfers: map[Digest]ZoneTransfer{}, next: map[Token]Digest{}, closed: map[string]bool{}, byZone: map[tree.ID][]Digest{}, zoneIndex: map[ZoneTransfer]Digest{}, genesis: root.Token()}, nil
}

// clone copies the facts and rebuilds their lookups: linear in the history,
// with no validation. Certificates are immutable once stored.
func (a *Authority) clone() *Authority {
	out, _ := NewAuthority(a.Genesis)
	for digest, c := range a.Certificates {
		out.put(digest, c)
	}
	for digest, z := range a.ZoneTransfers {
		out.putZone(digest, z)
	}
	out.live = maps.Clone(a.live)
	out.observed = a.observed.Clone()
	out.skipped = slices.Clone(a.skipped)
	if a.base != nil {
		cp := *a.base
		cp.Context = a.base.Context.Clone()
		cp.Grants = slices.Clone(a.base.Grants)
		out.base = &cp
	}
	return out
}
func (a *Authority) put(digest Digest, c Certificate) {
	a.Certificates[digest] = c
	a.next[c.Previous] = digest
	a.closed[c.Operation] = true
	delete(a.live, c.Previous)
	for _, token := range c.Additional {
		a.next[token] = digest
		delete(a.live, token)
	}
	for i, g := range c.Outputs {
		t := Token{digest, i}
		a.live[t] = FrontierGrant{Token: t, Grant: g, Created: c.Op}
	}
	a.observed.Observe(c.Op)
}
func (a *Authority) putZone(digest Digest, z ZoneTransfer) {
	a.ZoneTransfers[digest] = z
	a.byZone[z.Zone.ID] = append(a.byZone[z.Zone.ID], digest)
	a.zoneIndex[z] = digest
}

// Closed reports whether a region certificate completed operation: its
// per-zone transfers no longer override any grant.
func (a *Authority) Closed(operation string) bool {
	if a.closed[operation] {
		return true
	}
	for _, z := range a.ZoneTransfers {
		if z.Operation == operation && z.Parent != (Token{}) && !a.IsLive(z.Parent) {
			return true
		}
	}
	return false
}

func (a *Authority) zoneClosed(z ZoneTransfer) bool {
	return a.closed[z.Operation] || z.Parent != (Token{}) && !a.IsLive(z.Parent)
}

// GenesisToken is the root of every authority chain.
func (a *Authority) GenesisToken() Token { return a.genesis }

// KnowsZoneTransfer reports whether this exact transfer is already known.
func (a *Authority) KnowsZoneTransfer(z ZoneTransfer) bool {
	_, ok := a.zoneIndex[z]
	return ok
}
func (a *Authority) Grant(token Token) (Grant, error) {
	if g, ok := a.live[token]; ok {
		return g.Grant, nil
	}
	if token == a.genesis && a.base == nil {
		return Grant{Holder: a.Genesis.Holder}, nil
	}
	c, ok := a.Certificates[token.Certificate]
	if !ok {
		return Grant{}, ErrDependency
	}
	if token.Index < 0 || token.Index >= len(c.Outputs) {
		return Grant{}, ErrConflict
	}
	return c.Outputs[token.Index], nil
}
func (a *Authority) Successor(token Token) (Certificate, bool) {
	digest, ok := a.next[token]
	return a.Certificates[digest], ok
}
func (a *Authority) Add(c Certificate) error {
	if c.Cluster != a.Genesis.Cluster || c.Operation == "" || len(c.Outputs) == 0 {
		return ErrConflict
	}
	if a.observed.Contains(c.Op) {
		if _, ok := a.Certificates[c.Digest()]; ok {
			return nil
		}
		for _, old := range a.Certificates {
			if old.Op == c.Op {
				return ErrConflict
			}
		}
		return nil // compacted operation: obsolete, never permission to install
	}
	if existing, ok := a.Successor(c.Previous); ok {
		if existing.Digest() == c.Digest() {
			return nil
		}
		return ErrConflict
	}
	if !a.IsLive(c.Previous) {
		return ErrDependency
	}
	parent, err := a.Grant(c.Previous)
	if err != nil {
		return err
	}
	if parent.Holder != c.From {
		return ErrConflict
	}
	if c.Op.Actor != "" && (c.Op.Actor != c.From.Storage || c.Op.Sequence == 0) {
		return ErrConflict
	}
	if len(c.Additional) > 0 {
		if len(c.Additional) != 1 || c.Additional[0] == c.Previous || len(c.Outputs) != 1 || c.Outputs[0].Holder != c.From {
			return ErrConflict
		}
		extra, ok := a.live[c.Additional[0]]
		if !ok {
			return ErrDependency
		}
		if extra.Grant.Holder != c.From {
			return ErrConflict
		}
		merged, ok := tree.CoalesceRegions(parent.Region, extra.Grant.Region)
		if !ok {
			return ErrConflict
		}
		parent.Region = merged
	}

	regions := make([]tree.Region, 0, len(c.Outputs))
	for _, output := range c.Outputs {
		if !output.Holder.Valid() || !output.Region.Valid() {
			return ErrConflict
		}
		overlap, ok := output.Region.Intersect(parent.Region)
		if !ok || overlap != output.Region {
			return ErrConflict
		}
		for _, previous := range regions {
			if _, ok := output.Region.Intersect(previous); ok {
				return ErrConflict
			}
		}
		regions = append(regions, output.Region)
	}
	if !tree.CoversRegions(parent.Region, regions) {
		return fmt.Errorf("authority partition has a gap: %w", ErrConflict)
	}
	c.Outputs = slices.Clone(c.Outputs)
	c.Additional = slices.Clone(c.Additional)
	a.put(c.Digest(), c)
	return nil
}

// Merge accepts reordered chains atomically. Missing ancestors must be fetched;
// callers retain their old state and frontier when a batch is incomplete.
func (a *Authority) Merge(certificates []Certificate) error {
	draft := a.clone()
	pending := append([]Certificate(nil), certificates...)
	for len(pending) > 0 {
		next := make([]Certificate, 0, len(pending))
		for _, c := range pending {
			err := draft.Add(c)
			if errors.Is(err, ErrDependency) {
				next = append(next, c)
			} else if err != nil {
				return err
			}
		}
		if len(next) == len(pending) {
			return ErrDependency
		}
		pending = next
	}
	*a = *draft
	return nil
}

func (a *Authority) AddZoneTransfer(z ZoneTransfer) error {
	if z.DataDigest == (Digest{}) || z.Operation == "" || (z.Zone.Collection == "" || z.Zone.Location == "") || !z.From.Valid() || !z.To.Valid() || z.To == z.From {
		return fmt.Errorf("invalid ZoneTransfer op=%s zone=%s/%s from=%v to=%v: %w", z.Operation, z.Zone.Collection, z.Zone.Location, z.From, z.To, ErrConflict)
	}
	if z.Parent != (Token{}) {
		if !a.IsLive(z.Parent) {
			if z.Parent == a.genesis || a.observed.Contains(z.ParentDot) {
				return nil
			}
			return ErrDependency
		}
		g := a.live[z.Parent].Grant
		if g.Holder != z.From || !g.Region.Contains(z.Zone.ID) {
			return ErrConflict
		}
	} else if a.base != nil {
		return ErrDependency
	}
	if a.KnowsZoneTransfer(z) {
		return nil
	}
	d := z.Digest()
	// One operation flips a zone once. Same-address transfers are few, so the
	// conflict check needs no scan of the whole history.
	for _, digest := range a.byZone[z.Zone.ID] {
		old := a.ZoneTransfers[digest]
		if old.Operation == z.Operation && old.Zone.Collection == z.Zone.Collection && old.Zone.Location == z.Zone.Location {
			return fmt.Errorf("ZoneTransfer seq/holder mismatch op=%s zone=%s/%s old=%v new=%v: %w", z.Operation, z.Zone.Collection, z.Zone.Location, old, z, ErrConflict)
		}
	}
	a.putZone(d, z)
	return nil
}

func (a *Authority) MergeZoneTransfers(transfers []ZoneTransfer) error {
	for _, z := range transfers {
		if err := a.AddZoneTransfer(z); err != nil {
			return err
		}
	}
	return nil
}

func (a *Authority) ZoneTransferOf(zone tree.ZoneKey, holder Holder) (ZoneTransfer, bool) {
	var found ZoneTransfer
	ok := false
	for _, digest := range a.byZone[zone.ID] {
		z := a.ZoneTransfers[digest]
		if z.Zone.Key() != zone.Key() {
			continue
		}
		if holder.Valid() && z.To != holder {
			continue
		}
		if ok && Hash(found) != Hash(z) && found.To != z.To {
			return ZoneTransfer{}, false
		}
		found, ok = z, true
	}
	return found, ok
}

// HolderOf is durable authority for one geometric id: the leaf grant's holder,
// replaced by ZoneTransfer.To while that grant is still unconsumed. Distinct
// collections at the same location are resolved by HolderOfZone.
func (a *Authority) HolderOf(id tree.ID) (Holder, Token, error) {
	return a.holderOf(id, "", "")
}

// HolderOfZone is durable authority for one (collection, location) zone.
func (a *Authority) HolderOfZone(zone tree.ZoneKey) (Holder, Token, error) {
	return a.holderOf(zone.ID, zone.Collection, zone.Location)
}

func (a *Authority) holderOf(id tree.ID, collection, location string) (Holder, Token, error) {
	leaves, err := a.Leaves(tree.Point(id))
	if err != nil {
		return Holder{}, Token{}, err
	}
	if len(leaves) != 1 {
		return Holder{}, Token{}, ErrConflict
	}
	token := leaves[0]
	grant, err := a.Grant(token)
	if err != nil {
		return Holder{}, Token{}, err
	}
	for _, digest := range a.byZone[id] {
		z := a.ZoneTransfers[digest]
		if collection != "" && (z.Zone.Collection != collection || z.Zone.Location != location) {
			continue
		}
		if z.From.VNode == grant.Holder.VNode && z.From.Storage == grant.Holder.Storage && !a.zoneClosed(z) {
			return z.To, token, nil
		}
	}
	return grant.Holder, token, nil
}

// ZoneHoldersIn lists the receivers of open zone transfers whose zone lies in
// region. A zone flipped on its own can sit on a holder that has no grant in
// that region, so a region-scoped read must ask them too.
func (a *Authority) ZoneHoldersIn(region tree.Region) []Holder {
	var out []Holder
	for _, z := range a.ZoneTransfers {
		if !a.zoneClosed(z) && region.Contains(z.Zone.ID) {
			out = append(out, z.To)
		}
	}
	return out
}

// Leaves intersects a requested region with the known terminal grants. A stale
// result is a routing hint; the holder's disk still decides whether it can ACK.
func (a *Authority) Leaves(region tree.Region) ([]Token, error) {
	var out []Token
	for t, g := range a.live {
		if _, ok := g.Grant.Region.Intersect(region); ok {
			out = append(out, t)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if d := bytes.Compare(out[i].Certificate[:], out[j].Certificate[:]); d != 0 {
			return d < 0
		}
		return out[i].Index < out[j].Index
	})
	return out, nil
}
