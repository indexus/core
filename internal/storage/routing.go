package storage

import (
	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/tree"
)

// RoutingSnapshot is immutable knowledge, never permission to write. Its
// private backing state cannot escape to routing, summaries or observers.
// Only Store's transactional methods can install authority or emit ACKs.
type RoutingSnapshot struct{ snapshot *causalSnapshot }

func (r RoutingSnapshot) Identity() (tree.VNodeDescriptor, causal.Genesis) {
	return r.snapshot.state.Root, r.snapshot.state.Genesis
}

// Current returns an independent view; callers may change their copy.
func (r RoutingSnapshot) Current() *tree.View   { return r.snapshot.view.Clone() }
func (r RoutingSnapshot) Digest() causal.Digest { return r.snapshot.membershipDigest }

// RoutingDigest covers membership history and physical placements, not data
// handoff certificates or local installation. A hint never grants authority.
func (r RoutingSnapshot) RoutingDigest() causal.Digest { return r.snapshot.routingDigest }

func (r RoutingSnapshot) Frontier() causal.Frontier { return r.snapshot.replica.Frontier() }

// FactsDigest identifies immutable certified facts only. It is never a fence
// or a cached permission to write; local control must still be checked in TX.
func (r RoutingSnapshot) FactsDigest() causal.Digest { return r.snapshot.inputDigest }

// HasOpenTransfer reports whether any outgoing transfer in the cached control
// snapshot has not yet finished installation.
func (r RoutingSnapshot) HasOpenTransfer() bool {
	for _, tr := range r.snapshot.state.Transfers {
		if !tr.Installed {
			return true
		}
	}
	return false
}

func (r RoutingSnapshot) Placement(vnode string) (causal.Holder, causal.Digest, error) {
	return r.snapshot.replica.Placement(vnode)
}

// Route follows XOR membership and physical placement. This is a hint; writes
// must still pass the target disk's transactional authority check.
func (r RoutingSnapshot) Route(id tree.ID) (causal.Holder, error) {
	owner, _ := r.snapshot.view.OwnerName(id)
	holder, _, err := r.Placement(owner)
	return holder, err
}

// HolderOfZone resolves known authority for forwarding. It does not establish
// that the named host installed its bytes or can currently acknowledge writes.
func (r RoutingSnapshot) HolderOfZone(zone tree.ZoneKey) (causal.Holder, causal.Token, error) {
	return r.snapshot.replica.HolderOfZone(zone)
}

// Grants returns detached values for discovery. It exposes no proof maps,
// installed-token slices, writable handles or authority mutation methods.
func (r RoutingSnapshot) Grants(region tree.Region) ([]causal.Grant, error) {
	tokens, err := r.snapshot.replica.Leaves(region)
	if err != nil {
		return nil, err
	}
	grants := make([]causal.Grant, 0, len(tokens))
	for _, token := range tokens {
		grant, err := r.snapshot.replica.Grant(token)
		if err != nil {
			return nil, err
		}
		grants = append(grants, grant)
	}
	return grants, nil
}

// QueryHolders is every holder a read of region must ask: the terminal grants
// that intersect it and the receivers of open zone transfers inside it, one per
// host.
func (r RoutingSnapshot) QueryHolders(region tree.Region) ([]causal.Holder, error) {
	grants, err := r.Grants(region)
	if err != nil {
		return nil, err
	}
	hosts := map[string]bool{}
	var out []causal.Holder
	add := func(h causal.Holder) {
		h = r.snapshot.replica.ForwardPlacement(h)
		if !hosts[h.Host] {
			hosts[h.Host] = true
			out = append(out, h)
		}
	}
	for _, g := range grants {
		add(g.Holder)
	}
	for _, h := range r.snapshot.replica.ZoneHoldersIn(region) {
		add(h)
	}
	return out, nil
}

// AuthorityDigest is a derived repair hint; it never authorizes a mutation.
func (r RoutingSnapshot) AuthorityDigest() causal.Digest {
	r.snapshot.authorityDigestOnce.Do(func() {
		installed := 0
		for _, transfer := range r.snapshot.state.Transfers {
			if transfer.Installed {
				installed++
			}
		}
		r.snapshot.authorityDigest = causal.Hash(struct {
			Delta     causal.TopologyDelta
			Installed []causal.Token
			Transfers int
		}{r.snapshot.state.Delta, r.snapshot.state.Installed, installed})
	})
	return r.snapshot.authorityDigest
}

// CachedFactsDigest is a best-effort hint from an already-decoded committed
// snapshot. Unlike CausalRouting it never rebuilds on a cache miss. It grants
// no authority; callers must treat a miss as needing asynchronous refresh.
func (s *Store) CachedFactsDigest() (causal.Digest, bool) {
	if cached := s.committedCausal(); cached != nil {
		return cached.inputDigest, true
	}
	return causal.Digest{}, false
}

// CausalRouting returns only immutable queries over the exact persisted control
// snapshot. Full detached diagnostic state is available through CausalState.
func (s *Store) CausalRouting() (RoutingSnapshot, error) {
	if cached := s.committedCausal(); cached != nil {
		return RoutingSnapshot{snapshot: cached}, nil
	}
	cached, err := read(s, s.causalSnapshot)
	if err != nil {
		return RoutingSnapshot{}, err
	}
	return RoutingSnapshot{snapshot: cached}, nil
}

// CausalIdentity is the cluster's root and genesis, from the last commit's
// cached snapshot when there is one, so that a request need not wait for a
// write's fsync to check them.
func (s *Store) CausalIdentity() (tree.VNodeDescriptor, causal.Genesis, error) {
	if cached := s.committedCausal(); cached != nil {
		return cached.state.Root, cached.state.Genesis, nil
	}
	snapshot, err := s.CausalRouting()
	if err != nil {
		return tree.VNodeDescriptor{}, causal.Genesis{}, err
	}
	root, genesis := snapshot.Identity()
	return root, genesis, nil
}

func (s *Store) CausalKnowledge(frontier causal.Frontier) (root tree.VNodeDescriptor, genesis causal.Genesis, delta causal.TopologyDelta, err error) {
	err = s.view(func(tx *Tx) error {
		cached, e := s.causalSnapshot(tx)
		if e != nil {
			return e
		}
		root, genesis, delta = cached.state.Root, cached.state.Genesis, cached.replica.DeltaSince(frontier)
		return nil
	})
	return
}
