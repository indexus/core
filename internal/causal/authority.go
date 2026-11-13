package causal

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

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

// Certificate consumes exactly one token and partitions it into disjoint outputs.
// A chain for a particular key has one successor even when other keys split.
// Snapshot seals are bound by DataDigest; authority metadata alone is not an ACK.
type Certificate struct {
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
	Genesis       Genesis
	Certificates  map[Digest]Certificate
	ZoneTransfers map[Digest]ZoneTransfer
}

func NewAuthority(root Genesis) (*Authority, error) {
	if root.Cluster == "" || !root.Holder.Valid() {
		return nil, ErrConflict
	}
	return &Authority{Genesis: root, Certificates: map[Digest]Certificate{}, ZoneTransfers: map[Digest]ZoneTransfer{}}, nil
}
func (a *Authority) Grant(token Token) (Grant, error) {
	if token == a.Genesis.Token() {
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
	for _, c := range a.Certificates {
		if c.Previous == token {
			return c, true
		}
	}
	return Certificate{}, false
}
func (a *Authority) Add(c Certificate) error {
	if c.Cluster != a.Genesis.Cluster || c.Operation == "" || len(c.Outputs) == 0 {
		return ErrConflict
	}
	if existing, ok := a.Successor(c.Previous); ok {
		if existing.Digest() == c.Digest() {
			return nil
		}
		return ErrConflict
	}
	parent, err := a.Grant(c.Previous)
	if err != nil {
		return err
	}
	if parent.Holder != c.From {
		return ErrConflict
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
	a.Certificates[c.Digest()] = c
	return nil
}

// Merge accepts reordered chains atomically. Missing ancestors must be fetched;
// callers retain their old state and frontier when a batch is incomplete.
func (a *Authority) Merge(certificates []Certificate) error {
	draft, _ := NewAuthority(a.Genesis)
	for key, c := range a.Certificates {
		draft.Certificates[key] = c
	}
	for key, z := range a.ZoneTransfers {
		draft.ZoneTransfers[key] = z
	}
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
	a.Certificates = draft.Certificates
	a.ZoneTransfers = draft.ZoneTransfers
	return nil
}

type zoneTransferIdentity struct{ operation, collection, location string }

func (a *Authority) AddZoneTransfer(z ZoneTransfer) error {
	return a.addZoneTransfer(z, nil)
}

func (a *Authority) addZoneTransfer(z ZoneTransfer, index map[zoneTransferIdentity]Digest) error {
	if z.DataDigest == (Digest{}) || z.Operation == "" || (z.Zone.Collection == "" || z.Zone.Location == "") || !z.From.Valid() || !z.To.Valid() || z.To == z.From {
		return fmt.Errorf("invalid ZoneTransfer op=%s zone=%s/%s from=%v to=%v: %w", z.Operation, z.Zone.Collection, z.Zone.Location, z.From, z.To, ErrConflict)
	}
	d := z.Digest()
	if old, ok := a.ZoneTransfers[d]; ok {
		if Hash(old) != d {
			return fmt.Errorf("ZoneTransfer digest collision op=%s zone=%s/%s: %w", z.Operation, z.Zone.Collection, z.Zone.Location, ErrConflict)
		}
		return nil
	}
	key := zoneTransferIdentity{z.Operation, z.Zone.Collection, z.Zone.Location}
	var old ZoneTransfer
	var exists bool
	if index != nil {
		var prior Digest
		prior, exists = index[key]
		old = a.ZoneTransfers[prior]
	} else {
		for _, candidate := range a.ZoneTransfers {
			if candidate.Operation == z.Operation && candidate.Zone.Collection == z.Zone.Collection && candidate.Zone.Location == z.Zone.Location {
				old, exists = candidate, true
				break
			}
		}
	}
	if exists {
		if Hash(old) != d {
			return fmt.Errorf("ZoneTransfer seq/holder mismatch op=%s zone=%s/%s old=%v new=%v: %w", z.Operation, z.Zone.Collection, z.Zone.Location, old, z, ErrConflict)
		}
		return nil
	}
	a.ZoneTransfers[d] = z
	if index != nil {
		index[key] = d
	}
	return nil
}

func (a *Authority) MergeZoneTransfers(transfers []ZoneTransfer) error {
	// Build a temporary conflict index once per batch. Reconstructing a causal
	// history must be linear in its transfers, not a full scan for every fact.
	var index map[zoneTransferIdentity]Digest
	if len(transfers) > 1 {
		index = make(map[zoneTransferIdentity]Digest, len(a.ZoneTransfers)+len(transfers))
		for digest, z := range a.ZoneTransfers {
			index[zoneTransferIdentity{z.Operation, z.Zone.Collection, z.Zone.Location}] = digest
		}
	}
	for _, z := range transfers {
		if err := a.addZoneTransfer(z, index); err != nil {
			return err
		}
	}
	return nil
}

func (a *Authority) ZoneTransferOf(zone tree.ZoneKey, holder Holder) (ZoneTransfer, bool) {
	var found ZoneTransfer
	ok := false
	for _, z := range a.ZoneTransfers {
		if z.Zone.ID != zone.ID || z.Zone.Key() != zone.Key() {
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
	for _, z := range a.ZoneTransfers {
		if z.Zone.ID != id {
			continue
		}
		if collection != "" && (z.Zone.Collection != collection || z.Zone.Location != location) {
			continue
		}
		if z.From.VNode == grant.Holder.VNode && z.From.Storage == grant.Holder.Storage {
			completed := false
			for _, certificate := range a.Certificates {
				if certificate.Operation == z.Operation {
					completed = true
					break
				}
			}
			if !completed {
				return z.To, token, nil
			}
		}
	}
	return grant.Holder, token, nil
}

// Leaves intersects a requested region with the known terminal grants. A stale
// result is a routing hint; the holder's disk still decides whether it can ACK.
func (a *Authority) Leaves(region tree.Region) ([]Token, error) {
	var out []Token
	var visit func(Token) error
	visit = func(token Token) error {
		grant, err := a.Grant(token)
		if err != nil {
			return err
		}
		if _, ok := grant.Region.Intersect(region); !ok {
			return nil
		}
		if successor, ok := a.Successor(token); ok {
			// Every child names the same immutable certificate. Hash it once,
			// rather than serializing all outputs again for each output.
			digest := successor.Digest()
			for i := range successor.Outputs {
				if err := visit(Token{digest, i}); err != nil {
					return err
				}
			}
		} else {
			out = append(out, token)
		}
		return nil
	}
	return out, visit(a.Genesis.Token())
}
