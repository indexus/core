package causal

import (
	"bytes"
	"encoding/hex"
	"maps"
	"slices"
	"sort"

	"github.com/indexus/go-indexus-core/internal/tree"
)

// DotContext acknowledges observed authority operations, never a hole. The
// cloud is bounded by outstanding/out-of-order operations, not handoff history.
type DotRange struct {
	Actor       string
	First, Last uint64
}
type DotContext struct {
	Clock Frontier   `json:",omitempty"`
	Cloud []DotRange `json:",omitempty"`
}

func (c DotContext) Contains(d Dot) bool {
	if d.Actor == "" || d.Sequence == 0 {
		return false
	}
	if c.Clock[d.Actor] >= d.Sequence {
		return true
	}
	for _, r := range c.Cloud {
		if r.Actor == d.Actor && r.First <= d.Sequence && d.Sequence <= r.Last {
			return true
		}
	}
	return false
}
func (c *DotContext) normalize() {
	if c.Clock == nil {
		c.Clock = Frontier{}
	}
	sort.Slice(c.Cloud, func(i, j int) bool {
		a, b := c.Cloud[i], c.Cloud[j]
		return a.Actor < b.Actor || a.Actor == b.Actor && a.First < b.First
	})
	var ranges []DotRange
	for _, r := range c.Cloud {
		if r.Actor == "" || r.First == 0 || r.First > r.Last {
			continue
		}
		if r.Last <= c.Clock[r.Actor] {
			continue
		}
		if r.First <= c.Clock[r.Actor]+1 {
			c.Clock[r.Actor] = r.Last
			continue
		}
		if n := len(ranges); n > 0 && ranges[n-1].Actor == r.Actor && (r.First <= ranges[n-1].Last || r.First-ranges[n-1].Last == 1) {
			if r.Last > ranges[n-1].Last {
				ranges[n-1].Last = r.Last
			}
		} else {
			ranges = append(ranges, r)
		}
	}
	c.Cloud = ranges
}
func (c *DotContext) Observe(d Dot) {
	if d.Actor == "" || d.Sequence == 0 || c.Contains(d) {
		return
	}
	c.Cloud = append(c.Cloud, DotRange{d.Actor, d.Sequence, d.Sequence})
	c.normalize()
}
func (c DotContext) Clone() DotContext { return DotContext{maps.Clone(c.Clock), slices.Clone(c.Cloud)} }
func (c *DotContext) Merge(other DotContext) {
	if c.Clock == nil {
		c.Clock = Frontier{}
	}
	for actor, n := range other.Clock {
		if n > c.Clock[actor] {
			c.Clock[actor] = n
		}
	}
	c.Cloud = append(slices.Clone(c.Cloud), other.Cloud...)
	c.normalize()
}

type FrontierGrant struct {
	Token   Token
	Grant   Grant
	Created Dot `json:",omitzero"`
}

// AuthorityCheckpoint is a trusted crash-recovery checkpoint, not a proof from
// genesis. Receiving it does not install writable rights. Observed-remove merge
// preserves concurrent disjoint grants and rejects resurrection by old snapshots.
type AuthorityCheckpoint struct {
	Genesis Digest
	Context DotContext
	Grants  []FrontierGrant
}
type TopologyCheckpoint struct {
	Authority AuthorityCheckpoint
	// Admissions attest records already validated before ancestor compaction.
	// This changes the trust boundary explicitly: peers trust accepted checkpoints.
	Admissions []Digest
}

func (c *TopologyCheckpoint) Clone() *TopologyCheckpoint {
	if c == nil {
		return nil
	}
	cp := *c
	cp.Authority.Context = c.Authority.Context.Clone()
	cp.Authority.Grants = slices.Clone(c.Authority.Grants)
	cp.Admissions = slices.Clone(c.Admissions)
	return &cp
}
func grantLess(a, b FrontierGrant) bool {
	if d := bytes.Compare(a.Token.Certificate[:], b.Token.Certificate[:]); d != 0 {
		return d < 0
	}
	return a.Token.Index < b.Token.Index
}
func (a *Authority) checkpoint() AuthorityCheckpoint {
	out := AuthorityCheckpoint{Genesis: a.genesis.Certificate, Context: a.observed.Clone()}
	for _, g := range a.live {
		out.Grants = append(out.Grants, g)
	}
	sort.Slice(out.Grants, func(i, j int) bool { return grantLess(out.Grants[i], out.Grants[j]) })
	return out
}
func knownCreation(c DotContext, g FrontierGrant, genesis Token) bool {
	return g.Token == genesis || c.Contains(g.Created)
}
func (a *Authority) mergeCheckpoint(cp AuthorityCheckpoint) error {
	if cp.Genesis != a.genesis.Certificate {
		return ErrConflict
	}
	incoming := make(map[Token]FrontierGrant, len(cp.Grants))
	var regions []tree.Region
	for _, g := range cp.Grants {
		if !g.Grant.Region.Valid() || !g.Grant.Holder.Valid() || !knownCreation(cp.Context, g, a.genesis) {
			return ErrConflict
		}
		if _, exists := incoming[g.Token]; exists {
			return ErrConflict
		}
		for _, r := range regions {
			if _, overlap := r.Intersect(g.Grant.Region); overlap {
				return ErrConflict
			}
		}
		regions = append(regions, g.Grant.Region)
		incoming[g.Token] = g
	}
	if !tree.CoversRegions(tree.Region{}, regions) {
		return ErrDependency
	}
	next := make(map[Token]FrontierGrant)
	for token, g := range a.live {
		if other, ok := incoming[token]; ok {
			if g != other {
				return ErrConflict
			}
			next[token] = g
		} else if !knownCreation(cp.Context, g, a.genesis) {
			next[token] = g
		}
	}
	for token, g := range incoming {
		if _, ok := a.live[token]; !ok && !knownCreation(a.observed, g, a.genesis) {
			next[token] = g
		}
	}
	regions = nil
	for _, g := range next {
		for _, r := range regions {
			if _, ok := r.Intersect(g.Grant.Region); ok {
				return ErrConflict
			}
		}
		regions = append(regions, g.Grant.Region)
	}
	if !tree.CoversRegions(tree.Region{}, regions) {
		return ErrDependency
	}
	a.live = next
	a.observed.Merge(cp.Context)
	// Keep only the tail not acknowledged by this checkpoint. Admissions replace
	// historical membership proofs; local installation is checked separately.
	for d, c := range a.Certificates {
		if cp.Context.Contains(c.Op) {
			delete(a.Certificates, d)
			delete(a.next, c.Previous)
			for _, token := range c.Additional {
				delete(a.next, token)
			}
			delete(a.closed, c.Operation)
		}
	}
	current := a.checkpoint()
	a.base = &current
	return nil
}
func (a *Authority) compact() error {
	for _, c := range a.Certificates {
		if c.Op.Actor == "" || c.Op.Sequence == 0 {
			return ErrDependency
		}
	}
	cp := a.checkpoint()
	a.base = &cp
	for d, z := range a.ZoneTransfers {
		if a.closed[z.Operation] {
			delete(a.ZoneTransfers, d)
		}
	}
	a.skipped = nil
	a.Certificates = map[Digest]Certificate{}
	a.next = map[Token]Digest{}
	a.closed = map[string]bool{}
	// Closed point overrides cannot survive frontier replacement.
	for d, z := range a.ZoneTransfers {
		if z.Parent != (Token{}) {
			if _, live := a.live[z.Parent]; !live {
				delete(a.ZoneTransfers, d)
			}
		}
	}
	a.byZone = map[tree.ID][]Digest{}
	a.zoneIndex = map[ZoneTransfer]Digest{}
	for d, z := range a.ZoneTransfers {
		a.byZone[z.Zone.ID] = append(a.byZone[z.Zone.ID], d)
		a.zoneIndex[z] = d
	}
	return nil
}
func (a *Authority) IsLive(t Token) bool  { _, ok := a.live[t]; return ok }
func (a *Authority) Creation(t Token) Dot { return a.live[t].Created }

func (t *TopologyReplica) checkpointState() *TopologyCheckpoint {
	if t.authority.base == nil {
		return nil
	}
	cp := &TopologyCheckpoint{Authority: *t.authority.base}
	cp.Authority.Context = t.authority.base.Context.Clone()
	cp.Authority.Grants = slices.Clone(t.authority.base.Grants)
	for d := range t.admitted {
		cp.Admissions = append(cp.Admissions, d)
	}
	sort.Slice(cp.Admissions, func(i, j int) bool { return bytes.Compare(cp.Admissions[i][:], cp.Admissions[j][:]) < 0 })
	return cp
}

// Compact replaces ancestry verification by this replica's accepted checkpoint.
// Pending admissions must finish first. No disk installation occurs here.
func (t *TopologyReplica) Compact() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	for dot := range t.records {
		if !t.ready[dot] {
			return ErrDependency
		}
	}
	for dot := range t.retirements {
		if !t.ready[dot] {
			return ErrDependency
		}
	}
	authority := t.authority.clone()
	if err := authority.compact(); err != nil {
		return err
	}
	admitted := maps.Clone(t.admitted)
	if admitted == nil {
		admitted = map[Digest]struct{}{}
	}
	for _, r := range t.records {
		admitted[Hash(r)] = struct{}{}
	}
	for _, r := range t.retirements {
		admitted[Hash(r)] = struct{}{}
	}
	for d := range t.moves {
		admitted[d] = struct{}{}
	}
	t.authority = authority
	t.admitted = admitted
	return nil
}

// AuthorityFromDelta validates from an accepted checkpoint, then its new tail.
func AuthorityFromDelta(g Genesis, d TopologyDelta) (*Authority, error) {
	a, err := NewAuthority(g)
	if err != nil {
		return nil, err
	}
	if d.Checkpoint != nil {
		if err := a.mergeCheckpoint(d.Checkpoint.Authority); err != nil {
			return nil, err
		}
	}
	for _, dot := range d.Skipped {
		a.observed.Observe(dot)
	}
	if err := a.Merge(d.Certificates); err != nil {
		return nil, err
	}
	if err := a.MergeZoneTransfers(d.ZoneTransfers); err != nil {
		return nil, err
	}
	return a, nil
}

// KnowsDelta names durable validated facts, including certificates represented
// by the checkpoint context. It never authorizes an installation.
func (t *TopologyReplica) KnowsDelta(d TopologyDelta) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.contains(d)
}

func (a *Authority) knowsCertificate(c Certificate) bool {
	if _, ok := a.Certificates[c.Digest()]; ok {
		return true
	}
	if !a.observed.Contains(c.Op) {
		return false
	}
	for _, old := range a.Certificates {
		if old.Op == c.Op {
			return false
		}
	}
	return a.base != nil
}

// CoalesceInstalled is local: both inputs must be installed on the same disk.
// It consumes both tokens atomically. The caller persists the returned installed
// set and counter with the checkpoint, or discards this detached replica.
func (t *TopologyReplica) CoalesceInstalled(holder Holder, installed []Token, sequence *uint64) ([]Token, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	have := make(map[Token]bool, len(installed))
	for _, token := range installed {
		have[token] = true
	}
	a := t.authority.clone()
	for {
		leaves, err := a.Leaves(tree.Region{})
		if err != nil {
			return nil, err
		}
		merged := false
		for i, x := range leaves {
			gx := a.live[x].Grant
			if !have[x] || gx.Holder != holder {
				continue
			}
			for _, y := range leaves[i+1:] {
				gy := a.live[y].Grant
				if !have[y] || gy.Holder != holder {
					continue
				}
				region, ok := tree.CoalesceRegions(gx.Region, gy.Region)
				if !ok {
					continue
				}
				*sequence++
				cert := Certificate{Op: Dot{holder.Storage, *sequence}, Cluster: a.Genesis.Cluster, Operation: "coalesce:" + tokenPairDigest(x, y), Previous: x, Additional: []Token{y}, From: holder, Outputs: []Grant{{Region: region, Holder: holder}}}
				if err := a.Add(cert); err != nil {
					return nil, err
				}
				delete(have, x)
				delete(have, y)
				have[Token{cert.Digest(), 0}] = true
				merged = true
				break
			}
			if merged {
				break
			}
		}
		if !merged {
			break
		}
	}
	t.authority = a
	var out []Token
	for token := range have {
		if a.IsLive(token) {
			out = append(out, token)
		}
	}
	sort.Slice(out, func(i, j int) bool { return grantLess(FrontierGrant{Token: out[i]}, FrontierGrant{Token: out[j]}) })
	return out, nil
}

func tokenPairDigest(a, b Token) string { d := Hash([]Token{a, b}); return hex.EncodeToString(d[:]) }

// AuthorityStatus reads compact authority facts only, never disk installation.
func (t *TopologyReplica) AuthorityStatus(token Token, dot Dot) (live, observed bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.authority.IsLive(token), t.authority.observed.Contains(dot)
}
