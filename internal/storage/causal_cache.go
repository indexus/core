package storage

import (
	"bytes"
	"github.com/indexus/go-indexus-core/internal/tree"
	"sync"
	"sync/atomic"

	"github.com/indexus/go-indexus-core/internal/causal"
)

// The cache is keyed by the version of the persisted control bytes (sha256,
// stored with them), not a wall clock or
// routing generation. A rolled-back transaction can never make a cache entry
// match different durable fences. Cached objects are not exposed for mutation.
type causalSnapshot struct {
	*causalKnowledge
	authorityDigest     causal.Digest
	authorityDigestOnce sync.Once
	version             []byte
	state               CausalState
	storageID           string
}

// Certified knowledge is independent of this disk's local staging, fences and
// installed bytes. It can be shared only when root, genesis and delta content
// match. Reusing it never reuses the local permission-to-write decision.
type causalKnowledge struct {
	root             tree.VNodeDescriptor
	genesis          causal.Genesis
	inputDigest      causal.Digest
	membershipDigest causal.Digest
	routingDigest    causal.Digest
	view             *tree.View
	known            map[causal.Digest]bool
	replica          *causal.TopologyReplica
	selfActive       bool
	selfPlacement    causal.Holder
	placementErr     error
}

func (s *Store) cachedCausal(version []byte) *causalSnapshot {
	if version == nil {
		return nil
	}
	for _, cached := range []*causalSnapshot{s.causalCache.Load(), s.causalPrevious.Load()} {
		if cached != nil && bytes.Equal(cached.version, version) {
			return cached
		}
	}
	return nil
}

// committedCausal is the cached snapshot of the last commit, read without
// waiting for an update in flight (which holds the rows lock through its
// fsync), or nil when it is not cached. The version check keeps a snapshot
// cached inside a transaction that rolled back from being taken for a commit.
func (s *Store) committedCausal() *causalSnapshot {
	var cached *causalSnapshot
	_ = s.peek(func(tx *Tx) error {
		cached = s.cachedCausal(controlVersion(tx))
		return nil
	})
	return cached
}

func (s *Store) causalSnapshot(tx *Tx) (*causalSnapshot, error) {
	version := controlVersion(tx)
	if cached := s.cachedCausal(version); cached != nil {
		return cached, nil
	}
	// A control change must not make every concurrent reader reconstruct the
	// same proof graph. This lock covers pure decoding/validation only, never
	// another database transaction or a network call.
	s.causalCacheMu.Lock()
	defer s.causalCacheMu.Unlock()
	if cached := s.cachedCausal(version); cached != nil {
		return cached, nil
	}
	state, version, err := readCausalControlVersion(tx)
	if err != nil {
		return nil, err
	}
	facts, err := s.causalKnowledge(state)
	if err != nil {
		return nil, err
	}
	cached := &causalSnapshot{causalKnowledge: facts, version: bytes.Clone(version), state: state}
	cached.storageID = storageID(tx)
	// Two exact-byte snapshots let overlapping old/new Bolt readers coexist.
	// Transaction IDs are deliberately not cache identities: rollback reuses
	// IDs, and neither an uncommitted fence nor its absence may leak across it.
	s.causalPrevious.Store(s.causalCache.Load())
	s.causalCache.Store(cached)
	return cached, nil
}

// knowledgeRebuilds counts reconstructions of the certified knowledge, for tests.
var knowledgeRebuilds atomic.Int64

// Called under causalCacheMu: cache-miss reconstruction is single-flight.
func (s *Store) causalKnowledge(state CausalState) (*causalKnowledge, error) {
	digest := state.Knowledge // causal.Hash(state.Delta), computed when written
	if digest == (causal.Digest{}) {
		digest = causal.Hash(state.Delta)
	}
	if known := s.causalFacts.Load(); known != nil && known.root == state.Root && known.genesis == state.Genesis && known.inputDigest == digest {
		return known, nil
	}
	knowledgeRebuilds.Add(1)
	replica, err := state.Replica()
	if err != nil {
		return nil, err
	}
	cached := newCausalKnowledge(s.node, state.Root, state.Genesis, digest, replica)
	s.causalFacts.Store(cached)
	return cached, nil
}

// newCausalKnowledge derives the cached facts of a validated replica.
func newCausalKnowledge(node string, root tree.VNodeDescriptor, genesis causal.Genesis, digest causal.Digest, replica *causal.TopologyReplica) *causalKnowledge {
	cached := &causalKnowledge{root: root, genesis: genesis, inputDigest: digest, replica: replica}
	view := replica.Current()
	cached.view = view
	cached.selfActive = view.HasName(node)
	cached.membershipDigest = causal.Digest(view.Digest)
	type route struct {
		Name      string
		Holder    causal.Holder
		Placement causal.Digest
	}
	routes := make([]route, 0, len(view.Active))
	for _, vnode := range view.Active {
		holder, proof, _ := replica.Placement(vnode.Name)
		routes = append(routes, route{vnode.Name, holder, proof})
	}
	cached.routingDigest = causal.Hash(struct {
		Genesis  causal.Genesis
		View     causal.Digest
		Frontier causal.Frontier
		Routes   []route
	}{genesis, cached.membershipDigest, replica.Frontier(), routes})
	cached.selfPlacement, _, cached.placementErr = replica.Placement(node)
	cached.known = map[causal.Digest]bool{}
	for _, d := range deltaDigests(replica.DeltaSince(nil)) {
		cached.known[d] = true
	}
	return cached
}
